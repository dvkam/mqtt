import type { BytePlatform } from './bytePlatform.js';
import type { PublishMessage } from './messageProperties.js';
import type { SubscriptionHandler, SubscriptionMessage } from './session.js';
import type { ReadonlyDeep } from './util/bytes.js';

const plus = 0x2b;
const hash = 0x23;
const slash = 0x2f;
const dollar = 0x24;
/** The highest Subscription Identifier, the largest Variable Byte Integer. */
const maxIdentifier = 268_435_455;

/**
 * Whether a valid Topic Filter without a `$share/` prefix matches a Topic Name (MQTT 5 section 4.7). It reads both strings
 * once and allocates nothing.
 */
export function matchesTopic(filter: string, topic: string): boolean {
  const first = filter.charCodeAt(0);
  // MQTT-4.7.2-1: a filter that starts with a wildcard matches no topic that starts with $.
  if ((first === plus || first === hash) && topic.charCodeAt(0) === dollar) return false;
  let at = 0;
  for (let index = 0; index < filter.length; index++) {
    const code = filter.charCodeAt(index);
    if (code === hash) return true;
    if (code === plus) while (at < topic.length && topic.charCodeAt(at) !== slash) at++;
    else if (at < topic.length && topic.charCodeAt(at) === code) at++;
    // `a/#` also matches its parent level `a` (section 4.7.1.2).
    else return at === topic.length && code === slash && filter.charCodeAt(index + 1) === hash;
  }
  return at === topic.length;
}

/** The part of a filter that selects topics. A shared subscription names its group before it: `$share/group/filter`. */
function topicFilter(filter: string): string {
  return filter.startsWith('$share/') ? filter.slice(filter.indexOf('/', 7) + 1) : filter;
}

/** Hands a message to one handler. `last` says that no other handler gets it, so the handler can own the bytes as they are. */
export type Deliver = (
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The handler receives the bytes of `message` as its own writable payload (the handlers in test/types/public-client-types.ts fill it). A read-only parameter type would be false for bytes that are handed on as writable.
  message: SubscriptionMessage,
  last: boolean,
) => void | Promise<void>;

/** A subscription handler. `handler` identifies it when the application subscribes to the filter again. */
export interface RouteTarget {
  readonly handler: unknown;
  readonly deliver: Deliver;
}

/** Whether the bytes of `message` already have the type that `toBytes` makes, as in every message of the same platform. */
function hasBytes<Bytes extends Uint8Array>(
  message: ReadonlyDeep<SubscriptionMessage>,
  toBytes: BytePlatform<Bytes>['bytes'],
): message is SubscriptionMessage<Bytes> {
  const { payload, correlationData } = message;
  return toBytes(payload) === payload && (correlationData === undefined || toBytes(correlationData) === correlationData);
}

/** Give every call of `onMessage` its own message, with bytes that no other handler can change. */
export function routeTarget<Bytes extends Uint8Array>(
  onMessage: SubscriptionHandler<Bytes>,
  toBytes: BytePlatform<Bytes>['bytes'],
): RouteTarget {
  return {
    handler: onMessage,
    // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The handler receives the payload of `message` as its own writable bytes. A read-only parameter type would be false for bytes that are handed on as writable.
    deliver(message, last): void | Promise<void> {
      // The last handler can own the message itself.
      if (last && hasBytes(message, toBytes)) return onMessage(message);
      const { payload, correlationData, ...fields } = message;
      const own: SubscriptionMessage<Bytes> = { ...fields, payload: toBytes(last ? payload : new Uint8Array(payload)) };
      if (correlationData !== undefined) own.correlationData = toBytes(last ? correlationData : new Uint8Array(correlationData));
      return onMessage(own);
    },
  };
}

export interface Route extends RouteTarget {
  /** The Subscription Identifier of its SUBSCRIBE, 0 when that had none. */
  readonly identifier: number;
  /** The filter that a topic must match. */
  readonly pattern: string;
  /** False once the subscription ended or another one replaced it. */
  active: boolean;
}

/** What the client knows about one filter while it has a handler or an unanswered command. */
interface FilterState {
  /** The handler that the broker accepted. */
  route?: Route;
  /** The handler of the last SUBSCRIBE without an answer that can still take effect. */
  candidate: Route | undefined;
  /** The commands without an answer by their number, each with the handler it brings. */
  readonly pending: Map<number, Route | undefined>;
  /** The last command that the broker accepted. */
  applied: number;
}

/** A SUBSCRIBE or UNSUBSCRIBE that can change a route. */
export interface RouteChange {
  /** The Subscription Identifier to send, 0 for none. */
  readonly identifier: number;
  /** The broker answered the command, or its connection ended without an answer. Only the first call counts. */
  readonly settle: (accepted: boolean) => void;
}

/**
 * The subscription handlers of one MQTT session. A session state shares one across its connections, because a broker that
 * resumes a session delivers to its subscriptions without a new SUBSCRIBE.
 *
 * A route changes when the client reads the SUBACK or UNSUBACK, before it reads the next packet. Answers to concurrent
 * commands can arrive in another order than the commands. Each command therefore has a number, and an answer to an older
 * command than the last accepted one for the filter changes nothing.
 */
export class SubscriptionRoutes {
  private readonly filters = new Map<string, FilterState>();
  private readonly identified = new Map<number, Route>();
  private commands = 0;
  private lastIdentifier = 0;
  /**
   * Whether the session can hold a subscription that was made without an identifier and has no handler here. A PUBLISH
   * without an identifier then belongs to that one, and not to a handler whose subscription has an identifier.
   */
  private unidentified = false;

  get empty(): boolean {
    return this.filters.size === 0;
  }

  /** A SUBSCRIBE is about to be sent. Without a target or a known filter there is no route to change. */
  subscribe(filter: string, target: Readonly<RouteTarget> | undefined, identifiers: boolean): RouteChange | undefined {
    if (target === undefined || !identifiers) this.unidentified = true;
    let state = this.filters.get(filter);
    if (target === undefined) return state === undefined ? undefined : this.change(filter, state);
    if (state === undefined) this.filters.set(filter, (state = { candidate: undefined, pending: new Map(), applied: 0 }));
    const { route, pending } = state;
    // The broker can still hold messages with the identifier of the subscription, so the same handler keeps it.
    if (route !== undefined && pending.size === 0 && route.handler === target.handler && (route.identifier !== 0) === identifiers)
      return this.change(filter, state, route);
    const candidate: Route = {
      handler: target.handler,
      deliver: target.deliver,
      identifier: identifiers ? this.nextIdentifier() : 0,
      pattern: route?.pattern ?? topicFilter(filter),
      active: true,
    };
    // The broker may send matching messages before the SUBACK (MQTT 5 section 3.8.4).
    if (candidate.identifier !== 0) this.identified.set(candidate.identifier, candidate);
    state.candidate = candidate;
    return this.change(filter, state, candidate);
  }

  /** An UNSUBSCRIBE is about to be sent. */
  unsubscribe(filter: string): RouteChange | undefined {
    const state = this.filters.get(filter);
    return state === undefined ? undefined : this.change(filter, state);
  }

  /**
   * The handlers that a message is for, each once, or undefined when it has none. `identifiers` says whether the broker of
   * this connection supports Subscription Identifiers. A resumed session can have handlers from a connection that differed.
   */
  match(
    { topic, subscriptionIdentifiers }: Readonly<Pick<PublishMessage, 'topic' | 'subscriptionIdentifiers'>>,
    identifiers: boolean,
  ): readonly Route[] | undefined {
    let routes: Route[] | undefined;
    if (subscriptionIdentifiers !== undefined) {
      for (const identifier of subscriptionIdentifiers) {
        const route = this.identified.get(identifier);
        // A session that the broker kept can use an identifier for a filter that this client does not know.
        if (route === undefined || !matchesTopic(route.pattern, topic)) continue;
        if (routes === undefined) routes = [route];
        else if (!routes.includes(route)) routes.push(route);
      }
      return routes;
    }
    const onlyUnidentified = identifiers && this.unidentified;
    for (const { route: accepted, candidate } of this.filters.values()) {
      const route = accepted ?? candidate;
      if (route === undefined || (onlyUnidentified && route.identifier !== 0) || !matchesTopic(route.pattern, topic)) continue;
      if (routes === undefined) routes = [route];
      else routes.push(route);
    }
    return routes;
  }

  /** The broker started a session without subscriptions. */
  clear(): void {
    for (const { route, pending } of this.filters.values()) {
      this.retire(route);
      for (const candidate of pending.values()) this.retire(candidate);
    }
    this.filters.clear();
    this.identified.clear();
    this.unidentified = false;
  }

  /**
   * The client continues a broker session whose subscriptions it does not know. An earlier process probably counted its
   * identifiers from 1, and the broker can still send messages with them. This process therefore starts at a random one.
   */
  adopt(random: () => number = Math.random): void {
    this.clear();
    this.unidentified = true;
    this.lastIdentifier = Math.floor(random() * maxIdentifier);
  }

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `change` counts the command in `state`, which the table shares between the commands of a filter. The rule accepts only a read-only type, and that would be false for this parameter.
  private change(filter: string, state: FilterState, target?: Route): RouteChange {
    const command = ++this.commands;
    state.pending.set(command, target);
    return {
      identifier: target?.identifier ?? 0,
      settle: (accepted) => {
        if (!state.pending.delete(command)) return;
        if (accepted && command > state.applied) {
          state.applied = command;
          if (state.route !== target) this.retire(state.route);
          state.route = target;
          // The broker handled the earlier commands before this one, so their handlers never take effect.
          for (const [earlier, candidate] of state.pending) if (earlier < command && candidate !== target) this.retire(candidate);
        } else if (state.route !== target) this.retire(target);
        state.candidate = undefined;
        for (const candidate of state.pending.values()) if (candidate?.active === true) state.candidate = candidate;
        if (state.route === undefined && state.pending.size === 0 && this.filters.get(filter) === state)
          this.filters.delete(filter);
      },
    };
  }

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `retire` marks `route` as ended, which a delivery that waits for its handler reads. The rule accepts only a read-only type, and that would be false for this parameter.
  private retire(route: Route | undefined): void {
    if (route === undefined) return;
    route.active = false;
    if (this.identified.get(route.identifier) === route) this.identified.delete(route.identifier);
  }

  private nextIdentifier(): number {
    do this.lastIdentifier = this.lastIdentifier === maxIdentifier ? 1 : this.lastIdentifier + 1;
    while (this.identified.has(this.lastIdentifier));
    return this.lastIdentifier;
  }
}

/** The routes as a session state holds them. */
export type SessionRoutes = Pick<SubscriptionRoutes, keyof SubscriptionRoutes>;

/**
 * Call every route that is still active, in the order of `routes`. The promise settles once every handler has, and it
 * rejects with the first failure. The broker sends the message again only after that, so no second call starts while a
 * handler still runs.
 */
// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The handlers receive the bytes of `message` as their own writable payload (the handlers in test/types/public-client-types.ts fill it). A read-only parameter type would be false for bytes that are handed on as writable.
export function deliverTo(routes: readonly Readonly<Route>[], message: SubscriptionMessage): void | Promise<void> {
  const [only] = routes;
  if (only !== undefined && routes.length === 1) return only.deliver(message, true);
  const calls: Promise<void>[] = [];
  for (const [index, route] of routes.entries()) {
    // An earlier handler of this message can have ended the subscription of a later one.
    if (route.active) calls.push((async () => route.deliver(message, index === routes.length - 1))());
  }
  return (async () => {
    await Promise.allSettled(calls);
    await Promise.all(calls);
  })();
}
