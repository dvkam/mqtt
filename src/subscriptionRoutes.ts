import type { BytePlatform } from './bytePlatform.js';
import type { PublishMessage } from './messageProperties.js';
import type { MessageHandler, ReceivedMessage } from './session.js';
import type { ReadonlyDeep } from './util/bytes.js';

const plus = 0x2b;
const hash = 0x23;
const slash = 0x2f;
const dollar = 0x24;
/** The highest Subscription Identifier, the largest Variable Byte Integer. */
export const maxIdentifier = 268_435_455;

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
export type Deliver = (message: ReceivedMessage, last: boolean) => void | Promise<void>;

/** A subscription handler. `handler` identifies it when the application subscribes to the filter again. */
export interface RouteTarget {
  readonly handler: unknown;
  readonly deliver: Deliver;
}

/** A filter and the handler of its subscription. */
export type FilterTarget = readonly [filter: string, target: RouteTarget];

/** Whether the bytes of `message` already have the type that `toBytes` makes, as in every message of the same platform. */
function hasBytes<Bytes extends Uint8Array>(
  message: ReadonlyDeep<ReceivedMessage>,
  toBytes: BytePlatform<Bytes>['bytes'],
): message is ReceivedMessage<Bytes> {
  const { payload, correlationData } = message;
  return toBytes(payload) === payload && (correlationData === undefined || toBytes(correlationData) === correlationData);
}

/** Give every call of `onMessage` its own message, with bytes that no other handler can change. */
export function routeTarget<Bytes extends Uint8Array>(
  onMessage: MessageHandler<Bytes>,
  toBytes: BytePlatform<Bytes>['bytes'],
): RouteTarget {
  return {
    handler: onMessage,
    deliver(message, last): void | Promise<void> {
      // The last handler can own the message itself.
      if (last && hasBytes(message, toBytes)) return onMessage(message);
      const { payload, correlationData, ...fields } = message;
      const own: ReceivedMessage<Bytes> = { ...fields, payload: toBytes(last ? payload : new Uint8Array(payload)) };
      if (correlationData !== undefined) own.correlationData = toBytes(last ? correlationData : new Uint8Array(correlationData));
      return onMessage(own);
    },
  };
}

/** The handler of one subscription. */
export interface Route extends RouteTarget {
  /** Whether its SUBSCRIBE carried the Subscription Identifier of the filter. */
  readonly identified: boolean;
}

/** A SUBSCRIBE or UNSUBSCRIBE without an answer. */
interface PendingCommand {
  /** The handler that it brings, or undefined when it brings none or can no longer take effect. */
  route: Route | undefined;
  sent: boolean;
}

/** What the client knows about one filter while it has a handler or an unanswered command. */
interface FilterState {
  /** The filter that a topic must match. */
  readonly pattern: string;
  /**
   * The Subscription Identifier of the filter, 0 until a SUBSCRIBE needs one. A new handler for the filter keeps it,
   * because the broker can send a message that it already holds with the old identifier (MQTT 5 section 3.8.4).
   */
  identifier: number;
  /** The handler that the broker accepted, or that it may have accepted when the connection ended before the SUBACK. */
  route: Route | undefined;
  /** Whether the broker accepted `route`. */
  confirmed: boolean;
  /**
   * The handler of the first SUBSCRIBE that the client sent and that has no answer. The broker answers commands in order,
   * so a message that arrives before the SUBACK most likely belongs to this one.
   */
  candidate: Route | undefined;
  /**
   * Whether the broker can hold messages of this filter without an identifier although `route` has one. An earlier
   * SUBSCRIBE had none, or an earlier process made it and this one cannot tell.
   */
  ambiguous: boolean;
  /** The commands without an answer by their number. */
  readonly pending: Map<number, PendingCommand>;
  /** The last command that the broker accepted. */
  applied: number;
}

/** A SUBSCRIBE or UNSUBSCRIBE that can change a route. */
export interface RouteChange {
  /** The Subscription Identifier to send, 0 for none. */
  readonly identifier: number;
  /** The client writes the command next, so the broker can send messages for it. */
  readonly sent: () => void;
  /**
   * The broker accepted or refused the command, or its connection ended without an answer, which is undefined. Only the
   * first call counts.
   */
  readonly settle: (accepted: boolean | undefined) => void;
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
  /** The filters of each identifier. Only `identify` can give two filters the same one. */
  private readonly identified = new Map<number, FilterState[]>();
  private readonly identify: ((filter: string) => number) | undefined;
  private commands = 0;
  private lastIdentifier = 0;
  /**
   * Whether the session can hold a subscription without an identifier. A PUBLISH without one then belongs to that one, and
   * not to a handler whose subscription always had an identifier.
   */
  private unidentified = false;
  /** Whether an earlier process made the subscriptions and no client of this one named the handlers of its filters. */
  private incomplete = false;

  /**
   * A session that outlives the process needs the identifier of a filter again after a restart, so its store supplies
   * `identify`. Other sessions count from 1, which keeps the identifier in each PUBLISH short.
   */
  constructor(identify?: (filter: string) => number) {
    this.identify = identify;
  }

  get empty(): boolean {
    return this.filters.size === 0;
  }

  /** A SUBSCRIBE is about to be sent. Without a target or a known filter there is no route to change. */
  subscribe(filter: string, target: Readonly<RouteTarget> | undefined, identifiers: boolean): RouteChange | undefined {
    if (target === undefined || !identifiers) this.unidentified = true;
    if (target === undefined) return this.unsubscribe(filter);
    const state = this.filter(filter);
    if (identifiers) this.name(filter, state);
    else state.ambiguous = true;
    return this.change(filter, state, { ...target, identified: identifiers });
  }

  /** An UNSUBSCRIBE is about to be sent. */
  unsubscribe(filter: string): RouteChange | undefined {
    const state = this.filters.get(filter);
    return state === undefined ? undefined : this.change(filter, state);
  }

  /**
   * The handlers that a message is for, each once, or undefined when it has none. `identifiers` says whether the broker of
   * this connection supports Subscription Identifiers. A resumed session can have handlers from a connection that differed.
   * `fallback` says whether the client options have a handler.
   */
  match(
    { topic, subscriptionIdentifiers }: Readonly<Pick<PublishMessage, 'topic' | 'subscriptionIdentifiers'>>,
    identifiers: boolean,
    fallback: boolean,
  ): readonly Route[] | undefined {
    let routes: Route[] | undefined;
    if (subscriptionIdentifiers !== undefined) {
      for (const identifier of subscriptionIdentifiers) {
        // A session that the broker kept can use an identifier for a filter that this client does not know.
        for (const { route: accepted, candidate, pattern } of this.identified.get(identifier) ?? []) {
          const route = accepted ?? candidate;
          if (route === undefined || !matchesTopic(pattern, topic)) continue;
          if (routes === undefined) routes = [route];
          else if (!routes.includes(route)) routes.push(route);
        }
      }
      return routes;
    }
    const anyRoute = !identifiers || !this.unidentified;
    let possible: Route[] | undefined;
    for (const { route: accepted, candidate, pattern, ambiguous } of this.filters.values()) {
      const route = accepted ?? candidate;
      if (route === undefined) continue;
      const certain = anyRoute || !route.identified;
      if ((!certain && (fallback || !ambiguous)) || !matchesTopic(pattern, topic)) continue;
      if (certain) (routes ??= []).push(route);
      else (possible ??= []).push(route);
    }
    return routes ?? possible;
  }

  /** The broker started a session without subscriptions. */
  clear(): void {
    this.filters.clear();
    this.identified.clear();
    this.unidentified = false;
    this.incomplete = false;
  }

  /** The client continues a broker session whose subscriptions an earlier process made, and `handlers` belong to them. */
  adopt(handlers: readonly FilterTarget[]): void {
    this.clear();
    this.unidentified = true;
    this.incomplete = true;
    for (const [filter, target] of handlers) this.restore(filter, target);
  }

  /**
   * A client that resumed the adopted session names the handlers of its filters. Only the first one that has any fills the
   * gaps. After that this process knows the subscriptions, and a new filter needs an accepted SUBSCRIBE.
   */
  complete(handlers: readonly FilterTarget[]): void {
    if (!this.incomplete || handlers.length === 0) return;
    this.incomplete = false;
    const known = new Set(this.filters.keys());
    for (const [filter, target] of handlers) if (!known.has(filter)) this.restore(filter, target);
  }

  /** Whether `complete` can still add the handler of a subscription that an earlier process made. */
  get completable(): boolean {
    return this.incomplete;
  }

  private restore(filter: string, target: Readonly<RouteTarget>): void {
    const state = this.filter(filter);
    state.ambiguous = true;
    this.name(filter, state);
    state.route = { ...target, identified: true };
  }

  private filter(filter: string): FilterState {
    let state = this.filters.get(filter);
    if (state === undefined) {
      state = {
        pattern: topicFilter(filter),
        identifier: 0,
        route: undefined,
        confirmed: false,
        candidate: undefined,
        ambiguous: false,
        pending: new Map(),
        applied: 0,
      };
      this.filters.set(filter, state);
    }
    return state;
  }

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `name` gives `state` its identifier. The rule accepts only a read-only type, and that would be false for this parameter.
  private name(filter: string, state: FilterState): void {
    if (state.identifier !== 0) return;
    const identifier = this.identify?.(filter) ?? this.nextIdentifier();
    state.identifier = identifier;
    const others = this.identified.get(identifier);
    if (others === undefined) this.identified.set(identifier, [state]);
    else others.push(state);
  }

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `change` counts the command in `state`, which the table shares between the commands of a filter. The rule accepts only a read-only type, and that would be false for this parameter.
  private change(filter: string, state: FilterState, target?: Route): RouteChange {
    const command = ++this.commands;
    const pending: PendingCommand = { route: target, sent: false };
    state.pending.set(command, pending);
    const choose = (): void => {
      state.candidate = undefined;
      for (const { route, sent } of state.pending.values()) if (sent) state.candidate ??= route;
    };
    return {
      identifier: target?.identified === true ? state.identifier : 0,
      // The broker may send matching messages before the SUBACK (MQTT 5 section 3.8.4).
      sent: () => {
        pending.sent = true;
        choose();
      },
      settle: (accepted) => {
        if (!state.pending.delete(command)) return;
        if (accepted === true && command > state.applied) {
          state.applied = command;
          state.route = target;
          state.confirmed = target !== undefined;
          // The broker handled the earlier commands before this one, so their handlers never take effect.
          for (const [earlier, entry] of state.pending) if (earlier < command) entry.route = undefined;
        } else if (accepted === undefined && pending.sent && target !== undefined && command > state.applied && !state.confirmed) {
          // The broker can hold the subscription although no SUBACK arrived. Its messages would find no handler later.
          state.route = target;
        }
        choose();
        if (state.route === undefined && state.pending.size === 0 && this.filters.get(filter) === state) this.forget(filter, state);
      },
    };
  }

  private forget(filter: string, state: Readonly<Pick<FilterState, 'identifier'>>): void {
    this.filters.delete(filter);
    const others = this.identified
      .get(state.identifier)
      ?.filter((other: Readonly<Pick<FilterState, 'identifier'>>) => other !== state);
    if (others === undefined) return;
    if (others.length === 0) this.identified.delete(state.identifier);
    else this.identified.set(state.identifier, others);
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
 * Call every route, in the order of `routes`. The promise settles once every handler has, and it
 * rejects with the first failure. The broker sends the message again only after that, so no second call starts while a
 * handler still runs.
 */
export function deliverTo(routes: readonly Readonly<Route>[], message: ReceivedMessage): void | Promise<void> {
  const [only] = routes;
  if (only !== undefined && routes.length === 1) return only.deliver(message, true);
  const calls: Promise<void>[] = [];
  for (const [index, route] of routes.entries()) {
    calls.push((async () => route.deliver(message, index === routes.length - 1))());
  }
  return (async () => {
    await Promise.allSettled(calls);
    await Promise.all(calls);
  })();
}
