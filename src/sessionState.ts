import { inboundQosTwo, type InboundQosTwo } from './inboundQosTwo.js';
import { MqttError } from './mqttError.js';
import type { OutgoingPublication } from './publication.js';
import { publishSize } from './publicationAdmission.js';
import type { ConnectionInfo, DroppedPublication, UncertainPublication } from './session.js';
import { utf8Length } from './util/utf8.js';
import { SubscriptionRoutes, type SessionRoutes } from './subscriptionRoutes.js';
import type { ReadonlyDeep } from './util/bytes.js';

const sessionStateBrand: unique symbol = Symbol('SessionState');

/**
 * The client side of an MQTT session that outlives one connection. It holds each QoS 1 and QoS 2 publication that was
 * written and whose exchange has not ended, with its Packet Identifier. It also holds the Packet Identifier of each
 * inbound QoS 2 publication that the application received and that the broker has not released with PUBREL, and the
 * highest QoS at which the broker can deliver to the subscriptions of the session. Pass the same object as
 * `sessionState` to every connection of the session. When a connection sends Clean Start false and the broker answers
 * with Session Present true, the client continues each stored exchange with its Packet Identifier. It sends PUBREL for
 * a QoS 2 publication that has its PUBREC, and the PUBLISH with DUP set for any other. The broker also delivers to the
 * subscriptions of the session again, so a connection with Clean Start false needs the handlers for that QoS. Without
 * them `connect()` rejects with `ERR_MQTT_INVALID_ARGUMENT` before the transport opens. When the broker answers with
 * Session Present false, the client drops everything stored. One connection uses the state at a time.
 *
 * A state holds a session from the first CONNACK that a connection with it accepts. That is a CONNACK with Session
 * Present false. Until then, and again after a reconnecting client reset it, it holds none. A CONNACK with Session
 * Present true then ends the connection with `ERR_MQTT_SESSION_MISSING`, because the broker continues a session the
 * client knows nothing of (MQTT-3.2.2-4), and the state still holds none. From the CONNACK that it accepts, the state
 * belongs to the Client Identifier of the connection, and `connect()` with another `clientId` rejects with
 * `ERR_MQTT_INVALID_ARGUMENT` before the transport opens (MQTT-3.1.3-2).
 *
 * If the transport took a CONNECT with Clean Start true and the client got no valid CONNACK, the broker may have
 * replaced the session. The state still lists its publications in `inFlight`, but `cleanStart: false` rejects with
 * `ERR_MQTT_INVALID_ARGUMENT` until a connection with `cleanStart: true` starts a new session.
 */
export interface SessionState {
  /** The Client Identifier of the session the state holds, including one the broker assigned. */
  readonly clientId: string | undefined;
  /** A key that no caller can name, so only the client makes a `SessionState`. */
  readonly [sessionStateBrand]: true;
  /**
   * The stored publications, in the order a resumed session continues them. First come the QoS 2 publications that have
   * their PUBREC, in the order the PUBRECs arrived, with `acknowledged` true. The others follow in the order they were
   * first written, with `acknowledged` false. The client drops a QoS 1 publication once its PUBACK arrives, and a QoS 2
   * publication once its PUBCOMP or a refusing PUBREC arrives.
   */
  readonly inFlight: readonly UncertainPublication[];
}

/** What a connection reports to a reconnecting client about the stored publications of their shared session. */
export interface SessionEvents {
  /** The broker replaced the session and the connection discarded its publications. */
  readonly dropped: (publications: readonly DroppedPublication[]) => void;
  /** The broker answered a publication that the connection continued after it resumed the session. */
  readonly resent: (
    kind: 'puback' | 'pubrec' | 'pubcomp',
    publication: Readonly<Pick<OutgoingPublication, 'topic' | 'tag' | 'outbox'>>,
    messageId: number,
    reasonCode: number,
  ) => void;
}

/**
 * A stored exchange that a resumed session continues. `released` is true for a QoS 2 publication that has its PUBREC,
 * which continues with PUBREL and whose publication keeps only the topic and the tag.
 */
export type StoredExchange = readonly [messageId: number, publication: OutgoingPublication, released: boolean];

/**
 * What a connection holds while it uses a session state. A state has one lease at a time. Every member that changes the
 * state is synchronous. A store that keeps its changes on a disk applies them to a copy in memory first and writes them
 * later, and `commit` says when they are durable.
 *
 * A lease ends with `release`, and also when `drop` of its binding runs. After that `record`, `settle`, `received`,
 * `completed`, `forget`, `requested`, `answered` and `granted` change nothing. The connection reports every SUBSCRIBE that
 * it never wrote before `release`, so the last commit includes it.
 */
export interface SessionLease {
  readonly sender?: import('./outboxLease.js').BoxSender;
  /** A file records an attempt before the broker can see CONNECT. */
  readonly beforeConnect?: () => Promise<void>;
  readonly state: SessionState;
  /**
   * Returns the session epoch that the lease writes to. The epoch counts the broker sessions that the state has held. It
   * goes up when a CONNACK with Session Present false replaces a session that the state held, and when `drop` runs.
   * `resume` with Session Present false moves the lease to the next epoch with the state when the state held a session.
   * When it held none, the lease keeps its epoch for the first session. After `drop` the lease keeps the epoch it had. A
   * call through a lease of an earlier epoch changes nothing.
   */
  readonly epoch: () => number;
  /** True when the transport takes a CONNECT with Clean Start true, false when the broker refuses that CONNECT. */
  readonly setCleanStartPending: (pending: boolean) => void;
  /**
   * Continue the stored session after CONNACK. Session Present false drops everything stored, and the state then holds
   * the new session of the connection's Client Identifier. With Session Present true, returns the stored exchanges in the
   * order to continue them. It returns the error that ends the connection when a publication no longer fits it, when
   * the state holds no session, or when the lease has ended.
   */
  readonly resume: (connection: Readonly<ConnectionInfo>) => MqttError | readonly StoredExchange[];
  /**
   * Store a copy of a new QoS 1 or QoS 2 publication before its first write, because the caller may reuse its payload
   * and Correlation Data once the publish settles. Throws instead of replacing a stored publication.
   */
  readonly record: (publication: ReadonlyDeep<OutgoingPublication>, messageId: number) => void;
  /** The copy that `record` stored. A PUBLISH that leaves after a commit is written from it. */
  readonly recorded: (messageId: number) => OutgoingPublication | undefined;
  /** A PUBACK arrived. `resent` says whether the connection sent the publication again after a resume. */
  readonly settle: (messageId: number, reasonCode: number, resent: boolean) => void;
  /**
   * A PUBREC arrived for a QoS 2 publication. A reason below 0x80 keeps its topic, tag and Packet Identifier for the PUBREL
   * and drops its payload. Any other reason ends the exchange.
   */
  readonly received: (messageId: number, reasonCode: number, resent: boolean) => void;
  /** A PUBCOMP arrived, which ends the exchange of a QoS 2 publication. */
  readonly completed: (messageId: number, reasonCode: number, resent: boolean) => void;
  /** The write budget refused a new publication before writing it, so the broker never saw it. */
  readonly forget: (messageId: number) => void;
  /**
   * The inbound QoS 2 publications whose exchange has not ended. The connection reports each step of a delivery. The
   * leases of a state share one record, because a handler can settle after its connection ended. The token of a delivery
   * keeps an outcome of an earlier epoch from changing anything.
   */
  readonly inbound: InboundQosTwo;
  /**
   * The subscription handlers of the session. The leases of a state share them, because a resumed session delivers to its
   * subscriptions without a new SUBSCRIBE. A process that restarts has none.
   */
  readonly routes: SessionRoutes;
  /**
   * The client writes a SUBSCRIBE at `qos` next. The broker can hold that subscription from then on, also when its SUBACK
   * never arrives. The QoS therefore counts until `answered`. `handled` says whether the subscription has a handler of its
   * own.
   */
  readonly requested: (qos: 0 | 1 | 2, handled?: boolean) => void;
  /** The SUBSCRIBE at `qos` got its SUBACK, or the client refused it before its write. */
  readonly answered: (qos: 0 | 1 | 2, handled?: boolean) => void;
  /** A SUBACK of this session granted `qos`. */
  readonly granted: (qos: 0 | 1 | 2, handled?: boolean) => void;
  readonly deliveryQos: SessionBinding['deliveryQos'];
  /**
   * Absent on a store that keeps nothing durable, such as the state in memory. Returns undefined when every change made
   * so far is durable. Otherwise it returns a promise that fulfills once every change made before the call is durable.
   * The promise rejects when the store failed or another writer took it, and every later call then rejects the same
   * way. The promises fulfill in the order of the calls.
   *
   * The client waits for it before it writes a packet that depends on a change: the first PUBLISH of a publication after
   * `record`, PUBREL after `received`, PUBREC after `inbound.delivered`, PUBCOMP after `inbound.release`, and any packet
   * after a `resume` that started a session. It also waits before it rejects a `publish()` whose publication
   * the broker refused or the write budget turned away. A rejected promise ends the session with its error.
   */
  readonly commit?: () => Promise<void> | undefined;
  /**
   * The attempt was canceled and calls `release` once its transport gave up. A file waits for that when it is closed.
   * Absent on a store without a `close`.
   */
  readonly ending?: () => void;
  /**
   * The connection ended. The state can be claimed again at once. Returns the promise of the last commit, or undefined
   * when every change is durable. `disconnect()` waits for that promise.
   */
  readonly release: () => Promise<void> | undefined;
}

/** A subscription of the reconnecting client. A file binds its handler before the first connection of this process. */
export type SessionFileSubscription = Readonly<{ topic: string; onMessage?: unknown }>;

/**
 * The session state as the core uses it. A store that survives a process restart provides the same members
 * and registers them with `registerSessionBinding`.
 */
export interface SessionBinding {
  /**
   * A session file defaults to Clean Start false and can report resends to a reconnecting client. `attach` returns the
   * binding for the attempts of that client. Until `detach`, no other connection can claim the file.
   */
  readonly file?: {
    readonly attach: (events: Readonly<SessionEvents>, subscriptions: readonly SessionFileSubscription[]) => SessionBinding;
  };
  readonly state: SessionState;
  /**
   * Reserve the state for the connection that will send `clientId`. Returns the lease. Returns the error that
   * `connect()` rejects with when another connection holds the state, when `clientId` is empty outside a new
   * session of a reconnecting client, or when the state holds the session of another Client Identifier.
   */
  readonly claim: (clientId: string, cleanStart?: boolean) => SessionLease | MqttError;
  /** Only the client that finished restoring subscriptions can start fresh outbox work. */
  readonly ready?: (state: Readonly<SessionState> | undefined) => void;
  /** A later manual resume must not report events to a stopped reconnecting client. */
  readonly detach?: () => void;
  /**
   * The highest QoS at which the broker can deliver to the subscriptions of the session. That is the highest QoS that a
   * SUBACK granted or that a SUBSCRIBE without a SUBACK requested. An unsubscribe does not lower it. Session Present
   * false and `drop` reset it to 0.
   */
  readonly deliveryQos: () => 0 | 1 | 2;
  /**
   * The same for the subscriptions without a handler of their own. Above 0, a connection that can resume the session needs
   * `onMessage` in the client options. The routes hold the handlers of the other subscriptions.
   */
  readonly fallbackQos: () => 0 | 1 | 2;
  /** Whether the state holds a session: a connection with it accepted a CONNACK, and no `drop` followed. */
  readonly holdsSession: () => boolean;
  /** An unanswered Clean Start may have replaced the session that the state holds. */
  readonly requiresCleanStart: () => boolean;
  /**
   * Delete every stored publication and inbound Packet Identifier, reset the delivery QoS, start the next session epoch
   * and return the publications. The state then holds no session until a connection with it accepts a CONNACK. A lease
   * that is held ends. If the caller passes a `clientId` that a session file does not belong to, the file throws an
   * `MqttError` and deletes nothing. A reconnecting client passes an empty one when its options have none.
   */
  readonly drop: (clientId?: string) => readonly DroppedPublication[];
}

const bindings = new WeakMap<object, SessionBinding>();
const noPayload = new Uint8Array(0);

/** Whether `value` is a Session Expiry Interval of at least `minimum` seconds. */
export function isSessionExpiryInterval(value: unknown, minimum: 0 | 1): value is number {
  return typeof value === 'number' && Number.isInteger(value) && value >= minimum && value <= 0xffff_ffff;
}

function invalid(message: string): MqttError {
  return new MqttError('ERR_MQTT_INVALID_ARGUMENT', message);
}

function conflict(message: string): MqttError {
  // The client ends the connection with a normal DISCONNECT, so the broker keeps the session.
  return new MqttError('ERR_MQTT_SESSION_CONFLICT', message, { reasonCode: 0 });
}

/**
 * The public state of a store. `inFlight` reads the stored publications in the order a resumed session continues them.
 * Internal: a store calls it once and passes the state in the binding it gives to `registerSessionBinding`.
 */
export function sessionStateOf(inFlight: () => readonly UncertainPublication[], clientId: () => string | undefined): SessionState {
  const state: SessionState = {
    [sessionStateBrand]: true,
    get clientId() {
      return clientId();
    },
    get inFlight() {
      return inFlight();
    },
  };
  return Object.freeze(state);
}

/**
 * Internal. Let a factory find `binding` when a caller passes `binding.state` as `sessionState`. No entry point exports
 * it. A store in another module of this package uses it, and so does the test binding of the conformance suite.
 */
export function registerSessionBinding(binding: Readonly<SessionBinding>): void {
  bindings.set(binding.state, binding);
}

type Stored = ReadonlyMap<number, OutgoingPublication>;

interface Exchanges {
  readonly publications: Stored;
  /** The QoS 2 publications that have their PUBREC, in the order the PUBRECs arrived (MQTT-4.6.0-4). */
  readonly releases: Stored;
  /** Forget every stored publication. */
  readonly clear: () => void;
  readonly steps: Pick<SessionLease, 'record' | 'recorded' | 'settle' | 'received' | 'completed' | 'forget'>;
}

/**
 * The stored publications of one lease and the steps that change them. Each lease gets its own maps, which start as
 * copies of what the state stores. The steps therefore need no check of their own to keep a lease that ended away from
 * the state, and a session state costs a publish what it cost before it had leases.
 */
function exchanges(
  stored: ReadonlyDeep<Stored>,
  storedReleases: ReadonlyDeep<Stored>,
  events: Readonly<SessionEvents> | undefined,
): Exchanges {
  const publications = new Map(stored);
  const releases = new Map(storedReleases);
  return {
    publications,
    releases,
    clear() {
      publications.clear();
      releases.clear();
    },
    steps: {
      record(publication: ReadonlyDeep<OutgoingPublication>, messageId) {
        // The client claims every stored identifier when it resumes, so no new publication can get one.
        if (publications.has(messageId) || releases.has(messageId))
          throw new Error('MQTT session state already stores Packet Identifier ' + String(messageId));
        const { payload, properties } = publication;
        const correlationData = properties?.correlationData;
        publications.set(messageId, {
          ...publication,
          payload: new Uint8Array(payload),
          properties:
            properties === undefined || correlationData === undefined
              ? properties
              : { ...properties, correlationData: new Uint8Array(correlationData) },
        });
      },
      recorded: (messageId) => publications.get(messageId),
      settle(messageId, reasonCode, resent) {
        const publication = resent ? publications.get(messageId) : undefined;
        publications.delete(messageId);
        if (publication !== undefined) events?.resent('puback', publication, messageId, reasonCode);
      },
      received(messageId, reasonCode, resent) {
        const publication = publications.get(messageId);
        if (publication === undefined) return;
        const { topic, tag } = publication;
        publications.delete(messageId);
        if (reasonCode < 128) {
          const released: OutgoingPublication = {
            topic,
            payload: noPayload,
            payloadBytes: 0,
            retain: false,
            properties: undefined,
            propertyBytes: 1,
            qos: 2,
          };
          if (tag !== undefined) released.tag = tag;
          releases.set(messageId, released);
        }
        if (resent) events?.resent('pubrec', publication, messageId, reasonCode);
      },
      completed(messageId, reasonCode, resent) {
        const publication = resent ? releases.get(messageId) : undefined;
        releases.delete(messageId);
        if (publication !== undefined) events?.resent('pubcomp', publication, messageId, reasonCode);
      },
      forget(messageId) {
        publications.delete(messageId);
      },
    },
  };
}

/** Pending requests count until SUBACK because the first matching message can arrive before it. */
export function subscriptionQos() {
  let grantedQos: 0 | 1 | 2 = 0;
  // The filters of the SUBSCRIBE packets without a SUBACK, by the QoS they requested.
  const unanswered: [number, number, number] = [0, 0, 0];
  return {
    requested(qos: 0 | 1 | 2) {
      unanswered[qos] += 1;
    },
    answered(qos: 0 | 1 | 2) {
      unanswered[qos] -= 1;
    },
    granted(qos: 0 | 1 | 2) {
      if (qos > grantedQos) grantedQos = qos;
    },
    deliveryQos: () => {
      if (grantedQos === 2 || unanswered[2] > 0) return 2;
      return grantedQos === 1 || unanswered[1] > 0 ? 1 : 0;
    },
    clear() {
      grantedQos = 0;
      unanswered.fill(0);
    },
  };
}

/** What every report about a stored publication names. */
function named(
  { topic, tag }: Readonly<Pick<OutgoingPublication, 'topic' | 'tag'>>,
  messageId: number,
): Pick<UncertainPublication, 'topic' | 'messageId' | 'tag'> {
  return tag === undefined ? { topic, messageId } : { topic, messageId, tag };
}

/** Bind a new in-memory store, with `events` for a reconnecting client. */
export function bindSessionState(
  observer?: Readonly<SessionEvents>,
  routes: SessionRoutes = new SubscriptionRoutes(),
): SessionBinding {
  let events = observer;
  // What the state stores: the maps of the lease that is held, and copies of them once it was released. `drop` puts new
  // maps here. A call through a lease that ended therefore reaches maps that nothing reads.
  let publications: Stored = new Map();
  let releases: Stored = new Map();
  const inbound = inboundQosTwo();
  const subscriptions = subscriptionQos();
  const unhandled = subscriptionQos();
  let epoch = 0;
  const inFlight = (): UncertainPublication[] => {
    const list: UncertainPublication[] = [];
    for (const [messageId, publication] of releases) list.push({ ...named(publication, messageId), qos: 2, acknowledged: true });
    for (const [messageId, publication] of publications)
      list.push({
        ...named(publication, messageId),
        qos: publication.qos ?? 1,
        acknowledged: false,
        ...(publication.outbox ? { outboxId: publication.outbox.id } : {}),
      });
    return list;
  };
  // The caller clears the maps next, so the copies that `record` made can leave without another copy.
  const giveUp = (): DroppedPublication[] => {
    const list: DroppedPublication[] = [];
    for (const [messageId, publication] of releases) list.push({ ...named(publication, messageId), qos: 2, acknowledged: true });
    for (const [messageId, publication] of publications) {
      if (publication.outbox) continue;
      const { payload, retain, properties, tag, qos = 1 } = publication;
      const options: DroppedPublication['options'] = { qos };
      if (tag !== undefined) options.tag = tag;
      if (retain) options.retain = true;
      list.push({
        ...named(publication, messageId),
        qos,
        acknowledged: false,
        payload,
        options:
          properties === undefined
            ? options
            : Object.assign(options, Object.fromEntries(Object.entries(properties).filter(([, value]) => value !== undefined))),
      });
    }
    return list;
  };
  let claimed = false;
  // The Client Identifier whose session the state holds. A CONNACK that the connection accepts sets it, and `drop`
  // clears it.
  let owner: string | undefined;
  let requiresCleanStart = false;
  const binding: SessionBinding = {
    state: sessionStateOf(inFlight, () => owner),
    detach() {
      events = undefined;
    },
    claim(clientId, cleanStart) {
      if (claimed) return invalid('MQTT session state is in use by another connection');
      // Only a reconnecting client can replace an empty identifier on its next attempt with the one the broker assigned.
      if (clientId === '' && !(events !== undefined && cleanStart === true && owner === undefined))
        return invalid('MQTT sessionState needs a clientId');
      if (owner !== undefined && owner !== clientId)
        return invalid('MQTT session state holds the session of another Client Identifier');
      claimed = true;
      let released = false;
      let unansweredCleanStart = false;
      let leaseEpoch = epoch;
      const { publications: own, releases: ownReleases, clear, steps } = exchanges(publications, releases, events);
      publications = own;
      releases = ownReleases;
      // A plain object with each member written out. V8 keeps the properties of an object literal with an accessor or a
      // spread in a hash table, and every call of a step would look its function up there.
      return {
        state: binding.state,
        epoch: () => leaseEpoch,
        setCleanStartPending(pending) {
          // A refusal only answers this CONNECT. An earlier unanswered Clean Start still rules out a resume.
          unansweredCleanStart = pending && owner !== undefined;
        },
        resume(connection) {
          if (released || leaseEpoch !== epoch) return conflict('MQTT session state no longer serves this connection');
          const stored: StoredExchange[] = [];
          if (!connection.sessionPresent) {
            unansweredCleanStart = false;
            requiresCleanStart = false;
            events?.dropped(giveUp());
            clear();
            inbound.clear();
            routes.clear();
            subscriptions.clear();
            unhandled.clear();
            // MQTT-3.2.2-5: the broker replaced the session that the state held, so the next epoch starts. A state that
            // held none gets its first session in the epoch it has.
            if (owner !== undefined) leaseEpoch = epoch += 1;
            owner = connection.clientId;
            return stored;
          }
          // MQTT-3.2.2-4: a client without session state must close the connection. After a DISCONNECT with reason 0 the
          // broker keeps its session for the Session Expiry Interval in effect, so a client that has its state can still
          // continue it. The message names the way out, because a reconnecting client stops with this error.
          if (owner === undefined)
            return new MqttError(
              'ERR_MQTT_SESSION_MISSING',
              'MQTT broker resumed a session that the session state does not hold. Connect with cleanStart: true to replace it',
              { reasonCode: 0 },
            );
          // A PUBREL fits every Maximum Packet Size the client accepts, and no CONNACK capability applies to it.
          for (const [messageId, publication] of ownReleases) stored.push([messageId, publication, true]);
          const limit = connection.maximumPacketSize ?? Number.POSITIVE_INFINITY;
          for (const [messageId, publication] of own) {
            const { topic, payloadBytes, propertyBytes, retain, qos = 1 } = publication;
            if (qos > connection.maximumQos)
              return conflict('MQTT broker no longer accepts the stored QoS ' + String(qos) + ' publications');
            if (publishSize(utf8Length(topic), payloadBytes, propertyBytes, qos) > limit)
              return conflict('Stored MQTT publication exceeds the Maximum Packet Size');
            if (retain && !connection.retainAvailable)
              return conflict('Stored MQTT publication is retained, and the broker no longer allows retained messages');
            stored.push([messageId, publication, false]);
          }
          return stored;
        },
        record: steps.record,
        recorded: steps.recorded,
        settle: steps.settle,
        received: steps.received,
        completed: steps.completed,
        forget: steps.forget,
        inbound,
        routes,
        deliveryQos: subscriptions.deliveryQos,
        requested(qos, handled = false) {
          if (released || leaseEpoch !== epoch) return;
          subscriptions.requested(qos);
          if (!handled) unhandled.requested(qos);
        },
        answered(qos, handled = false) {
          if (released || leaseEpoch !== epoch) return;
          subscriptions.answered(qos);
          if (!handled) unhandled.answered(qos);
        },
        granted(qos, handled = false) {
          if (released || leaseEpoch !== epoch) return;
          subscriptions.granted(qos);
          if (!handled) unhandled.granted(qos);
        },
        release() {
          if (released) return undefined;
          released = true;
          claimed = false;
          inbound.stopWaiting();
          // A lease that `drop` ended has nothing to leave. Any other leaves copies, so its own maps are no longer the
          // state.
          if (leaseEpoch === epoch) {
            // MQTT-3.1.2-4. Session Present on a later connection could refer to a new session, so it would be
            // unsafe to send these publications again or suppress a delivery by its old Packet Identifier.
            if (unansweredCleanStart) requiresCleanStart = true;
            publications = new Map(own);
            releases = new Map(ownReleases);
          }
          clear();
          return undefined;
        },
      };
    },
    deliveryQos: subscriptions.deliveryQos,
    fallbackQos: unhandled.deliveryQos,
    holdsSession: () => owner !== undefined,
    requiresCleanStart: () => requiresCleanStart,
    drop() {
      const dropped = giveUp();
      publications = new Map();
      releases = new Map();
      inbound.clear();
      routes.clear();
      subscriptions.clear();
      unhandled.clear();
      owner = undefined;
      requiresCleanStart = false;
      epoch += 1;
      return dropped;
    },
  };
  registerSessionBinding(binding);
  return binding;
}

/** The binding of a state that `createSessionState` made, or undefined for any other value. */
export function sessionBinding(state: unknown): SessionBinding | undefined {
  return typeof state === 'object' && state !== null ? bindings.get(state) : undefined;
}

/**
 * Create a session state that lives in memory. A restarted process starts with a new one, without the publications and
 * the inbound Packet Identifiers the earlier process held.
 */
export function createSessionState(): SessionState {
  return bindSessionState().state;
}
