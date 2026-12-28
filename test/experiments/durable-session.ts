import { MqttError } from '../../src/mqttError.js';
import type { OutgoingPublication } from '../../src/publication.js';
import type { ConnectionInfo } from '../../src/session.js';
import { bindSessionState, registerSessionBinding, type SessionBinding, type SessionLease } from '../../src/sessionState.js';
import type { ReadonlyDeep } from '../../src/util/bytes.js';

/** One change of the session state, with what a store needs to apply it again after a restart. */
export type Change =
  | Readonly<{ kind: 'session'; clientId: string; fresh: boolean }>
  | Readonly<{ kind: 'record'; messageId: number; publication: OutgoingPublication }>
  | Readonly<{ kind: 'settle' | 'received' | 'completed'; messageId: number; reasonCode: number }>
  | Readonly<{ kind: 'forget' | 'delivered' | 'released'; messageId: number }>
  | Readonly<{ kind: 'requested' | 'answered' | 'granted'; qos: 0 | 1 | 2 }>
  | Readonly<{ kind: 'drop' }>;

export interface DurableSessionOptions {
  /**
   * `hand` leaves every commit pending until the test calls `flush`. `grouped` writes the changes of one loop turn as one
   * batch, one turn after the first commit that waits, as a store with a group commit does.
   */
  readonly mode: 'hand' | 'grouped';
  /**
   * A defect that a store with a group commit can have, for the tests that show that the conformance suite finds it.
   * `eager batch` starts the batch inside the first `commit` of a turn. `lost promise` does the same and then returns
   * what its variable holds after the start, which is undefined.
   */
  readonly fault?: 'eager batch' | 'lost promise';
  /** The durable changes of an earlier store, which this one applies first. */
  readonly recovered?: readonly Change[];
}

export interface DurableSession {
  readonly binding: SessionBinding;
  /** Every change in the order it was made, as text. */
  readonly changes: () => readonly string[];
  /** The changes that are durable. They are a prefix of `changes`. */
  readonly durable: () => readonly string[];
  /** How many batches the store wrote. */
  readonly batches: () => number;
  /** How many times a lease called `commit`. */
  readonly commits: () => number;
  /** Make every change so far durable and fulfill the commits that wait. */
  readonly flush: () => void;
  /**
   * The next `commit` calls `flush` before it answers and then returns undefined, as a store that writes in the call
   * does. The commits that wait are fulfilled, and the code that waits for them has not resumed yet.
   */
  readonly flushInNextCommit: () => void;
  /** The storage fails. Every commit that waits rejects with `error`, and so does every later one. */
  readonly fail: (error: Readonly<Error>) => void;
  /** Resolves once no batch waits or runs. */
  readonly idle: () => Promise<void>;
  /** A new store that holds what this one made durable, as a process finds it after a restart. */
  readonly reopen: (options?: Readonly<Pick<DurableSessionOptions, 'mode'>>) => DurableSession;
}

/** A CONNACK as the session state reads it. */
export function connectionInfo(fields: Readonly<Partial<ConnectionInfo>> = {}): ConnectionInfo {
  return {
    clientId: 'client',
    sessionPresent: false,
    sessionExpiryInterval: 60,
    receiveMaximum: 65_535,
    maximumQos: 2,
    retainAvailable: true,
    keepAlive: 0,
    serverKeepAlive: 0,
    topicAliasMaximum: 0,
    wildcardSubscriptionAvailable: true,
    subscriptionIdentifiersAvailable: true,
    sharedSubscriptionAvailable: true,
    ...fields,
  };
}

function describe(change: ReadonlyDeep<Change>): string {
  if (change.kind === 'session') return change.fresh ? 'session started' : 'session adopted';
  if (change.kind === 'drop') return 'drop';
  return change.kind + ' ' + String('messageId' in change ? change.messageId : change.qos);
}

function copied(publication: ReadonlyDeep<OutgoingPublication>): OutgoingPublication {
  const { payload, properties } = publication;
  const correlationData = properties?.correlationData;
  return {
    ...publication,
    payload: new Uint8Array(payload),
    properties:
      properties === undefined || correlationData === undefined
        ? properties
        : { ...properties, correlationData: new Uint8Array(correlationData) },
  };
}

/**
 * A session state that keeps a log of its changes and says through `commit` when they are durable. The state itself is
 * the one in memory, so every rule of `src/sessionState.ts` applies. The log stands for the file of a journal: `reopen`
 * builds a new store from its durable part. The package does not export this code. The conformance suite and the wire
 * order tests use it.
 */
export function durableSession({ mode, fault, recovered = [] }: ReadonlyDeep<DurableSessionOptions>): DurableSession {
  const memory = bindSessionState();
  const log: Change[] = [];
  let durableCount = 0;
  let batches = 0;
  let failure: Readonly<Error> | undefined;
  // The batch that collects commits, and the one whose write runs.
  let waiting: PromiseWithResolvers<void> | undefined;
  let running: (PromiseWithResolvers<void> & { readonly upTo: number }) | undefined;
  // Whether the state holds a session, so that the log tells a started session from an adopted one.
  let held = false;
  let endLease: (() => void) | undefined;
  // Counts the sessions of the state as the epoch does. The steps of a subscribe() count after the lease was released.
  let generation = 0;

  const start = (): void => {
    const batch = waiting;
    if (batch === undefined || running !== undefined) return;
    waiting = undefined;
    batches += 1;
    const upTo = log.length;
    running = { ...batch, upTo };
    setImmediate(() => {
      running = undefined;
      if (failure !== undefined) return;
      durableCount = upTo;
      batch.resolve();
      start();
    });
  };

  const flush = (): void => {
    const batch = waiting;
    waiting = undefined;
    if (batch === undefined && durableCount === log.length) return;
    batches += 1;
    durableCount = log.length;
    batch?.resolve();
  };
  let flushInCommit = false;
  let commitCalls = 0;

  const commit = (): Promise<void> | undefined => {
    if (failure !== undefined) return Promise.reject(failure);
    if (flushInCommit) {
      flushInCommit = false;
      flush();
    }
    if (running !== undefined && log.length <= running.upTo) return running.promise;
    if (durableCount === log.length && running === undefined) return undefined;
    let batch = waiting;
    if (batch === undefined) {
      batch = Promise.withResolvers<void>();
      // A store with the `lost promise` defect hands this promise to nobody, and `fail` still rejects it.
      batch.promise.catch(() => {});
      waiting = batch;
    }
    if (mode === 'hand') return batch.promise;
    if (fault === undefined) {
      // The batch starts one loop turn later, so it takes every change of this turn.
      if (running === undefined) setImmediate(start);
      return batch.promise;
    }
    start();
    return fault === 'lost promise' ? waiting?.promise : batch.promise;
  };

  const claim = (clientId: string): SessionLease | MqttError => {
    if (failure !== undefined) return new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'The session store failed', { cause: failure });
    const inner = memory.claim(clientId);
    if (inner instanceof MqttError) return inner;
    let ended = false;
    endLease = () => {
      ended = true;
    };
    const note = (change: ReadonlyDeep<Change>): void => {
      if (!ended) log.push(change);
    };
    let mine = generation;
    const noteSubscribe = (kind: 'requested' | 'answered' | 'granted', qos: 0 | 1 | 2): void => {
      inner[kind](qos);
      if (mine === generation) log.push({ kind, qos });
    };
    const { inbound } = inner;
    return {
      epoch: inner.epoch,
      cleanStartSent: inner.cleanStartSent,
      cleanStartRefused: inner.cleanStartRefused,
      resume(connection, adopt) {
        const stored = inner.resume(connection, adopt);
        if (stored instanceof MqttError) return stored;
        if (!connection.sessionPresent) note({ kind: 'session', clientId: connection.clientId, fresh: true });
        else if (!held) note({ kind: 'session', clientId: connection.clientId, fresh: false });
        if (!connection.sessionPresent && held && mine === generation) generation += 1;
        mine = generation;
        held = true;
        return stored;
      },
      record(publication, messageId) {
        inner.record(publication, messageId);
        note({ kind: 'record', messageId, publication: copied(publication) });
      },
      settle(messageId, reasonCode, resent) {
        inner.settle(messageId, reasonCode, resent);
        note({ kind: 'settle', messageId, reasonCode });
      },
      received(messageId, reasonCode, resent) {
        inner.received(messageId, reasonCode, resent);
        note({ kind: 'received', messageId, reasonCode });
      },
      completed(messageId, reasonCode, resent) {
        inner.completed(messageId, reasonCode, resent);
        note({ kind: 'completed', messageId, reasonCode });
      },
      forget(messageId) {
        inner.forget(messageId);
        note({ kind: 'forget', messageId });
      },
      routes: inner.routes,
      inbound: {
        ...inbound,
        // A handler can settle after its connection ended, so these two reach the log without the lease.
        delivered(messageId, token) {
          const handling = inbound.phase(messageId) === 'handling';
          inbound.delivered(messageId, token);
          if (handling && inbound.phase(messageId) === 'delivered') log.push({ kind: 'delivered', messageId });
        },
        release(messageId) {
          const released = inbound.release(messageId);
          if (released === 'released') log.push({ kind: 'released', messageId });
          return released;
        },
      },
      requested(qos) {
        noteSubscribe('requested', qos);
      },
      answered(qos) {
        noteSubscribe('answered', qos);
      },
      granted(qos) {
        noteSubscribe('granted', qos);
      },
      commit(): Promise<void> | undefined {
        commitCalls += 1;
        return commit();
      },
      release(): Promise<void> | undefined {
        ended = true;
        void inner.release();
        return commit();
      },
    };
  };

  const binding: SessionBinding = {
    state: memory.state,
    claim,
    deliveryQos: memory.deliveryQos,
    holdsSession: memory.holdsSession,
    requiresCleanStart: memory.requiresCleanStart,
    drop() {
      const dropped = memory.drop();
      endLease?.();
      held = false;
      generation += 1;
      log.push({ kind: 'drop' });
      return dropped;
    },
  };

  // Apply the changes of the earlier store through the same members that made them.
  let lease: SessionLease | undefined;
  for (const change of recovered) {
    if (change.kind === 'drop') {
      void lease?.release();
      lease = undefined;
      binding.drop();
      continue;
    }
    if (change.kind === 'session') {
      void lease?.release();
      const claimed = claim(change.clientId);
      if (claimed instanceof MqttError) throw claimed;
      lease = claimed;
      const resumed = lease.resume(connectionInfo({ clientId: change.clientId, sessionPresent: !change.fresh }), true);
      if (resumed instanceof MqttError) throw resumed;
      continue;
    }
    if (lease === undefined) throw new Error('The log has a ' + change.kind + ' change before a session');
    switch (change.kind) {
      case 'record':
        lease.record(change.publication, change.messageId);
        break;
      case 'settle':
      case 'received':
      case 'completed':
        lease[change.kind](change.messageId, change.reasonCode, false);
        break;
      case 'forget':
        lease.forget(change.messageId);
        break;
      case 'delivered':
        lease.inbound.delivered(change.messageId, lease.inbound.begin(change.messageId));
        break;
      case 'released':
        lease.inbound.release(change.messageId);
        break;
      case 'requested':
      case 'answered':
      case 'granted':
        lease[change.kind](change.qos);
        break;
    }
  }
  void lease?.release();
  // Applying the changes logged them again. They are durable already.
  log.length = 0;
  log.push(...recovered);
  durableCount = log.length;
  waiting = undefined;

  registerSessionBinding(binding);
  return {
    binding,
    changes: () => log.map(describe),
    durable: () => log.slice(0, durableCount).map(describe),
    batches: () => batches,
    commits: () => commitCalls,
    flush,
    flushInNextCommit() {
      flushInCommit = true;
    },
    fail(error) {
      failure = error;
      const batch = waiting;
      waiting = undefined;
      batch?.reject(error);
      running?.reject(error);
    },
    async idle() {
      while (waiting !== undefined || running !== undefined)
        await new Promise<void>((resolve) => {
          setImmediate(resolve);
        });
    },
    reopen: (options) => durableSession({ mode: options?.mode ?? mode, recovered: log.slice(0, durableCount) }),
  };
}
