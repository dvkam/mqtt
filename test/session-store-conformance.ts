import { setImmediate } from 'node:timers/promises';
import { expect, test } from 'vitest';
import { MqttError } from '../src/mqttError.js';
import type { OutgoingPublication } from '../src/publication.js';
import type { ConnectionInfo } from '../src/session.js';
import type { SessionBinding, SessionLease, StoredExchange } from '../src/sessionState.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { connectionInfo } from './experiments/durable-session.js';

/** What a store that keeps its changes durable lets the suite do besides the binding. */
export interface DurableStore {
  /** Finish every commit that waits. */
  readonly settle: () => Promise<void>;
  /** How many batches the store wrote. */
  readonly batches: () => number;
  /** A new store that holds what this one made durable, as a process finds it after a restart. */
  readonly reopen: () => SessionStore | Promise<SessionStore>;
  /** Make the storage fail from now on. */
  readonly fail: (error: Readonly<Error>) => void;
}

/** A session state under test. `durable` is absent for a store that keeps nothing durable. */
export interface SessionStore {
  readonly binding: SessionBinding;
  readonly durable?: DurableStore;
}

export type StoreFactory = () => SessionStore | Promise<SessionStore>;

const present = connectionInfo({ sessionPresent: true });
const absent = connectionInfo();

function publication(topic: string, fields: ReadonlyDeep<Partial<OutgoingPublication>> = {}): OutgoingPublication {
  return {
    topic,
    payload: Uint8Array.of(1, 2),
    payloadBytes: 2,
    retain: false,
    properties: undefined,
    propertyBytes: 1,
    ...fields,
  };
}

function claim({ binding }: SessionStore, clientId = 'client'): SessionLease {
  const lease = binding.claim(clientId);
  if (lease instanceof MqttError) throw lease;
  return lease;
}

/** Make every change so far durable, on a store that has a commit. */
async function commit(store: SessionStore, lease: SessionLease): Promise<void> {
  const committed = lease.commit?.();
  await store.durable?.settle();
  await committed;
}

/** One connection: claim the state, read the CONNACK and make the outcome durable. */
async function connect(
  store: SessionStore,
  connection: Readonly<ConnectionInfo> = absent,
): Promise<readonly [lease: SessionLease, resumed: MqttError | readonly StoredExchange[]]> {
  const lease = claim(store, connection.clientId);
  const resumed = lease.resume(connection);
  await commit(store, lease);
  return [lease, resumed];
}

async function disconnect(store: SessionStore, lease: SessionLease): Promise<void> {
  const released = lease.release();
  await store.durable?.settle();
  await released;
}

function summary(resumed: Readonly<MqttError> | ReadonlyDeep<readonly StoredExchange[]>): unknown {
  if ('code' in resumed) return resumed.code;
  return resumed.map(([messageId, { topic }, released]) => [messageId, topic, released]);
}

type Case = readonly [name: string, run: (create: StoreFactory) => Promise<void>];

/** The rules for every session state. */
const cases: readonly Case[] = [
  [
    'one connection holds the state at a time',
    async (create) => {
      const store = await create();
      const first = claim(store);
      expect(store.binding.claim('client')).toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
      await disconnect(store, first);
      const second = claim(store);
      // A second release of the first lease does not free the state that the second lease holds.
      await disconnect(store, first);
      expect(store.binding.claim('client')).toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
      await disconnect(store, second);
      await disconnect(store, claim(store));
    },
  ],
  [
    'MQTT-3.1.3-2: the state belongs to the Client Identifier of its session',
    async (create) => {
      const store = await create();
      expect(store.binding.claim('')).toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
      // A state without a session belongs to no Client Identifier.
      await disconnect(store, claim(store, 'other'));
      const [lease] = await connect(store, connectionInfo({ clientId: 'a' }));
      await disconnect(store, lease);
      expect(store.binding.claim('b')).toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
      await disconnect(store, claim(store, 'a'));
      store.binding.drop();
      await disconnect(store, claim(store, 'b'));
    },
  ],
  [
    'an unanswered Clean Start prevents a resume until the state starts a new session or is reset',
    async (create) => {
      const store = await create();
      const [first] = await connect(store);
      await disconnect(store, first);
      const lost = claim(store);
      lost.setCleanStartPending(true);
      await disconnect(store, lost);
      lost.setCleanStartPending(false);
      expect(store.binding.requiresCleanStart()).toBe(true);
      const refused = claim(store);
      refused.setCleanStartPending(true);
      refused.setCleanStartPending(false);
      await disconnect(store, refused);
      expect(store.binding.requiresCleanStart()).toBe(true);
      const fresh = claim(store);
      fresh.setCleanStartPending(true);
      expect(fresh.resume(absent)).toEqual([]);
      await disconnect(store, fresh);
      expect(store.binding.requiresCleanStart()).toBe(false);
      const again = claim(store);
      again.setCleanStartPending(true);
      await disconnect(store, again);
      expect(store.binding.requiresCleanStart()).toBe(true);
      store.binding.drop();
      expect(store.binding.requiresCleanStart()).toBe(false);
    },
  ],
  [
    'MQTT-3.2.2-4: Session Present true needs a session that the state holds',
    async (create) => {
      const store = await create();
      expect(store.binding.holdsSession()).toBe(false);
      const [first, missing] = await connect(store, present);
      expect(missing).toMatchObject({ code: 'ERR_MQTT_SESSION_MISSING', reasonCode: 0 });
      // The CONNACK that the client refuses gives the state no session.
      expect(store.binding.holdsSession()).toBe(false);
      await disconnect(store, first);
      const [second, started] = await connect(store, absent);
      expect(summary(started)).toEqual([]);
      expect(store.binding.holdsSession()).toBe(true);
      await disconnect(store, second);
      expect(store.binding.holdsSession()).toBe(true);
      const [third, resumed] = await connect(store, present);
      expect(summary(resumed)).toEqual([]);
      await disconnect(store, third);
    },
  ],
  [
    'the stored exchanges come back in the order to continue them',
    async (create) => {
      const store = await create();
      const [lease] = await connect(store);
      lease.record(publication('a'), 1);
      lease.record(publication('b', { qos: 2 }), 2);
      lease.record(publication('c', { qos: 2 }), 3);
      lease.record(publication('d'), 4);
      lease.record(publication('e', { qos: 2 }), 5);
      lease.record(publication('f'), 6);
      // MQTT-4.6.0-4: the PUBRELs go out in the order the PUBRECs arrived.
      lease.received(3, 0, false);
      lease.received(2, 0, false);
      // MQTT-4.4.0-2: a refused publication is acknowledged and never sent again.
      lease.received(5, 0x80, false);
      lease.settle(1, 0, false);
      lease.forget(6);
      const stored = [
        { topic: 'c', messageId: 3, qos: 2, acknowledged: true },
        { topic: 'b', messageId: 2, qos: 2, acknowledged: true },
        { topic: 'd', messageId: 4, qos: 1, acknowledged: false },
      ];
      expect(store.binding.state.inFlight).toEqual(stored);
      await disconnect(store, lease);
      const [next, resumed] = await connect(store, present);
      expect(summary(resumed)).toEqual([
        [3, 'c', true],
        [2, 'b', true],
        [4, 'd', false],
      ]);
      next.completed(3, 0, true);
      next.settle(4, 0, true);
      expect(store.binding.state.inFlight).toEqual([{ topic: 'b', messageId: 2, qos: 2, acknowledged: true }]);
      await disconnect(store, next);
    },
  ],
  [
    'a stored publication is a copy, and its Packet Identifier is taken',
    async (create) => {
      const store = await create();
      const [lease] = await connect(store);
      const payload = Uint8Array.of(1, 2);
      const correlationData = Uint8Array.of(3, 4);
      const properties = {
        payloadFormatIndicator: undefined,
        messageExpiryInterval: undefined,
        contentType: undefined,
        responseTopic: undefined,
        correlationData,
        userProperties: undefined,
      };
      lease.record(publication('a', { payload, properties, propertyBytes: 6 }), 1);
      payload.fill(9);
      correlationData.fill(9);
      expect(() => {
        lease.record(publication('b'), 1);
      }).toThrow('1');
      lease.record(publication('c', { qos: 2 }), 2);
      lease.received(2, 0, false);
      expect(() => {
        lease.record(publication('d'), 2);
      }).toThrow('2');
      await disconnect(store, lease);
      const [next, resumed] = await connect(store, present);
      if (resumed instanceof MqttError) throw resumed;
      const [, [, stored] = []] = resumed;
      expect(stored).toMatchObject({
        topic: 'a',
        payload: Uint8Array.of(1, 2),
        properties: { correlationData: Uint8Array.of(3, 4) },
      });
      await disconnect(store, next);
    },
  ],
  [
    'a tag stays with its publication from PUBLISH to PUBCOMP',
    async (create) => {
      const store = await create();
      const [lease] = await connect(store);
      lease.record(publication('a', { tag: 'one' }), 1);
      lease.record(publication('a', { qos: 2, tag: 'two' }), 2);
      lease.record(publication('a'), 3);
      lease.received(2, 0, false);
      const expected = [
        { topic: 'a', messageId: 2, qos: 2, acknowledged: true, tag: 'two' },
        { topic: 'a', messageId: 1, qos: 1, acknowledged: false, tag: 'one' },
        { topic: 'a', messageId: 3, qos: 1, acknowledged: false },
      ];
      expect(store.binding.state.inFlight).toStrictEqual(expected);
      await disconnect(store, lease);
      const next = (await store.durable?.reopen()) ?? store;
      expect(next.binding.state.inFlight).toStrictEqual(expected);
      const [second, resumed] = await connect(next, present);
      if (resumed instanceof MqttError) throw resumed;
      expect(resumed.map(([messageId, { tag }]) => [messageId, tag])).toEqual([
        [2, 'two'],
        [1, 'one'],
        [3, undefined],
      ]);
      await disconnect(next, second);
    },
  ],
  [
    'drop hands over the payload and options of each publication without a PUBREC',
    async (create) => {
      const store = await create();
      const [lease] = await connect(store);
      const correlationData = Uint8Array.of(9);
      const properties = {
        payloadFormatIndicator: undefined,
        messageExpiryInterval: 60,
        contentType: undefined,
        responseTopic: 'reply',
        correlationData,
        userProperties: [
          ['k', '1'],
          ['k', '2'],
        ] satisfies [string, string][],
      };
      lease.record(publication('a', { retain: true, tag: 'one', properties, propertyBytes: 32 }), 1);
      lease.record(publication('b', { qos: 2, payload: new Uint8Array(0), payloadBytes: 0 }), 2);
      lease.record(publication('c', { qos: 2, tag: 'three' }), 3);
      lease.received(3, 0, false);
      await disconnect(store, lease);
      const next = (await store.durable?.reopen()) ?? store;
      const { inFlight } = next.binding.state;
      const dropped = next.binding.drop();
      expect(dropped).toEqual([
        { topic: 'c', messageId: 3, qos: 2, acknowledged: true, tag: 'three' },
        {
          topic: 'a',
          messageId: 1,
          qos: 1,
          acknowledged: false,
          tag: 'one',
          payload: Uint8Array.of(1, 2),
          options: {
            qos: 1,
            retain: true,
            tag: 'one',
            messageExpiryInterval: 60,
            responseTopic: 'reply',
            correlationData: Uint8Array.of(9),
            userProperties: [
              ['k', '1'],
              ['k', '2'],
            ],
          },
        },
        { topic: 'b', messageId: 2, qos: 2, acknowledged: false, payload: new Uint8Array(0), options: { qos: 2 } },
      ]);
      expect(dropped[0]).not.toHaveProperty('payload');
      // `inFlight` is a view of the store, so it hands out no bytes.
      for (const entry of inFlight) expect(entry).not.toHaveProperty('payload');
      expect(next.binding.state.inFlight).toEqual([]);
      const again = claim(next);
      await disconnect(next, again);
    },
  ],
  [
    'a stored publication that the connection cannot carry keeps the state',
    async (create) => {
      const store = await create();
      const [lease] = await connect(store);
      lease.record(publication('a', { retain: true }), 1);
      await disconnect(store, lease);
      const stored = [{ topic: 'a', messageId: 1, qos: 1, acknowledged: false }];
      for (const limits of [{ maximumQos: 0 }, { maximumPacketSize: 6 }, { retainAvailable: false }] as const) {
        const [next, resumed] = await connect(store, connectionInfo({ sessionPresent: true, ...limits }));
        expect(resumed).toMatchObject({ code: 'ERR_MQTT_SESSION_CONFLICT', reasonCode: 0 });
        expect(store.binding.state.inFlight).toEqual(stored);
        await disconnect(store, next);
      }
      const [last, resumed] = await connect(store, present);
      expect(summary(resumed)).toEqual([[1, 'a', false]]);
      await disconnect(store, last);
    },
  ],
  [
    'a lease that was released changes nothing',
    async (create) => {
      const store = await create();
      const [lease] = await connect(store);
      lease.record(publication('a'), 1);
      lease.record(publication('b', { qos: 2 }), 2);
      await disconnect(store, lease);
      const stored = store.binding.state.inFlight;
      expect(stored).toHaveLength(2);
      lease.record(publication('c'), 3);
      lease.settle(1, 0, false);
      lease.received(2, 0, false);
      lease.completed(2, 0, false);
      lease.forget(1);
      expect(lease.resume(present)).toBeInstanceOf(MqttError);
      expect(lease.resume(absent)).toBeInstanceOf(MqttError);
      expect(store.binding.state.inFlight).toEqual(stored);
      const [next, resumed] = await connect(store, present);
      expect(summary(resumed)).toEqual([
        [1, 'a', false],
        [2, 'b', false],
      ]);
      // The same holds while a later connection has the state, also for a second release.
      lease.forget(1);
      lease.forget(2);
      lease.received(2, 0, false);
      next.settle(1, 0, true);
      await disconnect(store, lease);
      expect(store.binding.state.inFlight).toEqual(stored.slice(1));
      await disconnect(store, next);
      expect(store.binding.state.inFlight).toEqual(stored.slice(1));
      if (store.durable) expect((await store.durable.reopen()).binding.state.inFlight).toEqual(stored.slice(1));
    },
  ],
  [
    'Session Present false and drop start the next epoch, and a lease of an earlier epoch changes nothing',
    async (create) => {
      const store = await create();
      let unused = 9;
      const late = (lease: SessionLease): void => {
        lease.record(publication('late'), unused++);
        lease.settle(1, 0, false);
        lease.received(1, 0, false);
        lease.completed(1, 0, false);
        lease.forget(1);
        lease.requested(2);
        lease.granted(2);
        expect(lease.resume(present)).toBeInstanceOf(MqttError);
        expect(lease.resume(absent)).toBeInstanceOf(MqttError);
      };
      // The first session of a state starts in the epoch that the state has.
      const first = claim(store);
      const epoch = first.epoch();
      first.resume(absent);
      expect(first.epoch()).toBe(epoch);
      await commit(store, first);
      first.record(publication('a'), 1);
      await disconnect(store, first);

      // MQTT-3.2.2-5: the broker replaced the session, so the state drops what it stored.
      const second = claim(store);
      expect(second.epoch()).toBe(epoch);
      second.resume(absent);
      expect(second.epoch()).toBe(epoch + 1);
      await commit(store, second);
      expect(store.binding.state.inFlight).toEqual([]);
      late(first);
      expect(store.binding.state.inFlight).toEqual([]);
      expect(store.binding.deliveryQos()).toBe(0);
      second.record(publication('b'), 1);
      await disconnect(store, second);

      expect(store.binding.drop()).toEqual([
        { topic: 'b', messageId: 1, qos: 1, acknowledged: false, payload: Uint8Array.of(1, 2), options: { qos: 1 } },
      ]);
      expect(store.binding.holdsSession()).toBe(false);
      late(first);
      late(second);
      expect(store.binding.state.inFlight).toEqual([]);
      expect(store.binding.deliveryQos()).toBe(0);

      // A lease that is held when drop runs ends with it.
      const third = claim(store);
      expect(third.epoch()).toBe(epoch + 2);
      third.resume(absent);
      expect(third.epoch()).toBe(epoch + 2);
      await commit(store, third);
      third.record(publication('c'), 1);
      expect(store.binding.drop()).toEqual([
        { topic: 'c', messageId: 1, qos: 1, acknowledged: false, payload: Uint8Array.of(1, 2), options: { qos: 1 } },
      ]);
      late(third);
      expect(store.binding.state.inFlight).toEqual([]);
      expect(store.binding.deliveryQos()).toBe(0);
      // The state stays reserved until that lease is released, and the release brings nothing back.
      expect(store.binding.claim('client')).toBeInstanceOf(MqttError);
      await disconnect(store, third);
      expect(store.binding.state.inFlight).toEqual([]);
      const fourth = claim(store);
      expect(fourth.epoch()).toBe(epoch + 3);
      expect(fourth.resume(present)).toMatchObject({ code: 'ERR_MQTT_SESSION_MISSING' });
      await disconnect(store, fourth);
    },
  ],
  [
    'an inbound delivery is known from the handler call to PUBREL, and its outcome reaches only its own record',
    async (create) => {
      const store = await create();
      const [lease] = await connect(store);
      const { inbound } = lease;
      const first = inbound.begin(1);
      expect(inbound.phase(1)).toBe('handling');
      expect(inbound.release(1)).toBe('handling');
      inbound.delivered(1, first);
      expect(inbound.phase(1)).toBe('delivered');
      expect(inbound.release(1)).toBe('released');
      expect(inbound.phase(1)).toBeUndefined();
      expect(inbound.release(1)).toBeUndefined();
      // A failed handler leaves no record.
      inbound.failed(2, inbound.begin(2));
      expect(inbound.phase(2)).toBeUndefined();
      // The outcome of an earlier delivery does not touch a later one with the same Packet Identifier.
      const earlier = inbound.begin(3);
      const later = inbound.begin(3);
      inbound.failed(3, earlier);
      expect(inbound.phase(3)).toBe('handling');
      inbound.delivered(3, earlier);
      expect(inbound.phase(3)).toBe('handling');
      inbound.delivered(3, later);
      expect(inbound.phase(3)).toBe('delivered');
      // A handler can settle after its connection ended. The next connection of the session waits for it.
      const outlives = inbound.begin(4);
      const lost = inbound.begin(5);
      const slow = inbound.begin(6);
      await disconnect(store, lease);
      const [next] = await connect(store, present);
      expect(next.inbound.phase(3)).toBe('delivered');
      expect(next.inbound.phase(4)).toBe('handling');
      const outcome = next.inbound.outcome(4);
      inbound.delivered(4, outlives);
      await expect(outcome).resolves.toBe(true);
      expect(next.inbound.phase(4)).toBe('delivered');
      let resumed = false;
      void next.inbound.outcome(6).then(() => {
        resumed = true;
      });
      await disconnect(store, next);
      inbound.delivered(6, slow);
      await setImmediate();
      expect(inbound.phase(6)).toBe('delivered');
      expect(resumed).toBe(false);
      // A new session knows none of them, and a late outcome changes nothing in it.
      const [last] = await connect(store, absent);
      expect(last.inbound.phase(3)).toBeUndefined();
      expect(last.inbound.phase(5)).toBeUndefined();
      inbound.delivered(5, lost);
      expect(last.inbound.phase(5)).toBeUndefined();
      await disconnect(store, last);
    },
  ],
  [
    'the granted QoS and the QoS of a SUBSCRIBE without a SUBACK last for the session',
    async (create) => {
      const store = await create();
      const [lease] = await connect(store);
      expect(store.binding.deliveryQos()).toBe(0);
      lease.granted(1);
      lease.granted(2);
      lease.granted(1);
      expect(store.binding.deliveryQos()).toBe(2);
      await disconnect(store, lease);
      const [next] = await connect(store, present);
      expect(store.binding.deliveryQos()).toBe(2);
      await disconnect(store, next);
      const [fresh] = await connect(store, absent);
      expect(store.binding.deliveryQos()).toBe(0);
      fresh.granted(1);
      await disconnect(store, fresh);
      // A connection that ended reports nothing more.
      fresh.granted(2);
      fresh.requested(2);
      fresh.answered(1);
      expect(store.binding.deliveryQos()).toBe(1);
      store.binding.drop();
      expect(store.binding.deliveryQos()).toBe(0);

      const [asking] = await connect(store, absent);
      asking.requested(1);
      expect(store.binding.deliveryQos()).toBe(1);
      asking.requested(2);
      asking.requested(2);
      asking.answered(2);
      // One of the two SUBSCRIBE packets still has no SUBACK.
      expect(store.binding.deliveryQos()).toBe(2);
      asking.answered(2);
      expect(store.binding.deliveryQos()).toBe(1);
      asking.requested(2);
      await disconnect(store, asking);
      const [resumed] = await connect(store, present);
      expect(store.binding.deliveryQos()).toBe(2);
      await disconnect(store, resumed);
      const [renewed] = await connect(store, absent);
      expect(store.binding.deliveryQos()).toBe(0);
      await disconnect(store, renewed);
    },
  ],
  [
    'only a subscription without a handler of its own needs the handler of the client options',
    async (create) => {
      const store = await create();
      const [lease] = await connect(store);
      lease.requested(2, true);
      lease.granted(2, true);
      expect([store.binding.deliveryQos(), store.binding.fallbackQos()]).toEqual([2, 0]);
      lease.requested(1);
      expect(store.binding.fallbackQos()).toBe(1);
      lease.answered(1);
      lease.answered(2, true);
      expect([store.binding.deliveryQos(), store.binding.fallbackQos()]).toEqual([2, 0]);
      lease.granted(1);
      await disconnect(store, lease);
      expect(store.binding.fallbackQos()).toBe(1);
      const [fresh] = await connect(store, absent);
      expect(store.binding.fallbackQos()).toBe(0);
      fresh.granted(1);
      await disconnect(store, fresh);
      store.binding.drop();
      expect(store.binding.fallbackQos()).toBe(0);
    },
  ],
];

/** The rules for a store without a commit. */
const volatileCases: readonly Case[] = [
  [
    'a store that keeps nothing durable has no commit, and its release waits for nothing',
    async (create) => {
      const store = await create();
      const [lease] = await connect(store);
      lease.record(publication('a'), 1);
      expect(lease.commit).toBeUndefined();
      expect(lease.release()).toBeUndefined();
    },
  ],
];

/** The rules for a store whose changes survive a restart. */
const durableCases: readonly Case[] = [
  [
    'commit returns a promise while a change is not durable, and undefined once all are',
    async (create) => {
      const store = await create();
      const lease = claim(store);
      expect(lease.commit?.()).toBeUndefined();
      // The first session of a state is a change.
      lease.resume(absent);
      const started = lease.commit?.();
      expect(started).toBeInstanceOf(Promise);
      await store.durable?.settle();
      await started;
      expect(lease.commit?.()).toBeUndefined();
      for (const change of [
        () => {
          lease.record(publication('a'), 1);
        },
        () => {
          lease.record(publication('b', { qos: 2 }), 2);
        },
        () => {
          lease.settle(1, 0, false);
        },
        () => {
          lease.received(2, 0, false);
        },
        () => {
          lease.completed(2, 0, false);
        },
        () => {
          lease.inbound.delivered(7, lease.inbound.begin(7));
        },
        () => {
          lease.inbound.release(7);
        },
        () => {
          lease.requested(1);
        },
        () => {
          lease.granted(1);
        },
        () => {
          lease.answered(1);
        },
      ]) {
        change();
        // The first commit after a change is the one that starts a batch.
        const first = lease.commit?.();
        const second = lease.commit?.();
        expect(first).toBeInstanceOf(Promise);
        expect(second).toBeInstanceOf(Promise);
        const order: string[] = [];
        void first?.then(() => order.push('first'));
        void second?.then(() => order.push('second'));
        await store.durable?.settle();
        await first;
        await second;
        expect(order).toEqual(['first', 'second']);
        expect(lease.commit?.()).toBeUndefined();
      }
      await disconnect(store, lease);
    },
  ],
  [
    'the changes of one turn share one batch',
    async (create) => {
      const store = await create();
      const [lease] = await connect(store);
      const before = store.durable?.batches() ?? 0;
      const commits: (Promise<void> | undefined)[] = [];
      for (const messageId of [1, 2, 3, 4]) {
        lease.record(publication('a'), messageId);
        commits.push(lease.commit?.());
      }
      await store.durable?.settle();
      for (const committed of commits) await committed;
      expect((store.durable?.batches() ?? 0) - before).toBe(1);
      await disconnect(store, lease);
    },
  ],
  [
    'a reopened store holds every change that a commit covered, and nothing after it',
    async (create) => {
      const store = await create();
      const [lease] = await connect(store);
      lease.record(publication('a'), 1);
      lease.record(publication('b', { qos: 2 }), 2);
      lease.record(publication('c', { qos: 2 }), 3);
      lease.record(publication('d'), 4);
      lease.record(publication('e'), 5);
      lease.received(3, 0, false);
      lease.received(2, 0, false);
      lease.completed(3, 0, false);
      lease.settle(1, 0, false);
      lease.forget(5);
      lease.inbound.delivered(7, lease.inbound.begin(7));
      lease.inbound.delivered(8, lease.inbound.begin(8));
      lease.inbound.release(8);
      // A handler that still runs has delivered nothing.
      lease.inbound.begin(9);
      lease.requested(2);
      lease.granted(1);
      await commit(store, lease);
      const stored = [
        { topic: 'b', messageId: 2, qos: 2, acknowledged: true },
        { topic: 'd', messageId: 4, qos: 1, acknowledged: false },
      ];
      // These changes are lost with the process.
      lease.record(publication('f'), 6);
      lease.settle(4, 0, false);
      lease.inbound.release(7);
      const reopened = await store.durable?.reopen();
      if (reopened === undefined) throw new Error('A durable store reopens');
      expect(reopened.binding.state.inFlight).toEqual(stored);
      expect(reopened.binding.deliveryQos()).toBe(2);
      expect(reopened.binding.holdsSession()).toBe(true);
      expect(reopened.binding.claim('other')).toBeInstanceOf(MqttError);
      const [next, resumed] = await connect(reopened, present);
      expect(summary(resumed)).toEqual([
        [2, 'b', true],
        [4, 'd', false],
      ]);
      expect(next.inbound.phase(7)).toBe('delivered');
      expect(next.inbound.phase(8)).toBeUndefined();
      expect(next.inbound.phase(9)).toBeUndefined();
      await disconnect(reopened, next);

      // A new session and a reset survive a restart too.
      const [again] = await connect(reopened, absent);
      again.record(publication('g'), 1);
      await disconnect(reopened, again);
      const third = await reopened.durable?.reopen();
      expect(third?.binding.state.inFlight).toEqual([{ topic: 'g', messageId: 1, qos: 1, acknowledged: false }]);
      expect(third?.binding.deliveryQos()).toBe(0);
      third?.binding.drop();
      const dropped = third === undefined ? undefined : claim(third, 'other');
      if (third === undefined || dropped === undefined) throw new Error('A durable store reopens');
      await disconnect(third, dropped);
      const fourth = await third.durable?.reopen();
      expect(fourth?.binding.state.inFlight).toEqual([]);
      expect(fourth?.binding.holdsSession()).toBe(false);
      expect(fourth?.binding.claim('other')).not.toBeInstanceOf(MqttError);
    },
  ],
  [
    'the release of a lease returns its last commit, and the state can be claimed at once',
    async (create) => {
      const store = await create();
      const [lease] = await connect(store);
      lease.record(publication('a'), 1);
      const released = lease.release();
      expect(released).toBeInstanceOf(Promise);
      const next = claim(store);
      await store.durable?.settle();
      await released;
      expect((await store.durable?.reopen())?.binding.state.inFlight).toEqual([
        { topic: 'a', messageId: 1, qos: 1, acknowledged: false },
      ]);
      await disconnect(store, next);
      expect(next.release()).toBeUndefined();
    },
  ],
  [
    'a store that failed rejects every commit and refuses the next claim',
    async (create) => {
      const store = await create();
      const [lease] = await connect(store);
      lease.record(publication('a'), 1);
      const waiting = lease.commit?.();
      const failure = new Error('The disk is gone');
      store.durable?.fail(failure);
      await expect(waiting).rejects.toBe(failure);
      await expect(lease.commit?.()).rejects.toBe(failure);
      lease.record(publication('b'), 2);
      await expect(lease.commit?.()).rejects.toBe(failure);
      await expect(lease.release()).rejects.toBe(failure);
      expect(store.binding.claim('client')).toBeInstanceOf(MqttError);
      // What was durable before the failure is still there after a restart.
      expect((await store.durable?.reopen())?.binding.state.inFlight).toEqual([]);
    },
  ],
];

/** The names of the cases that `create` fails, for a test that shows that the suite finds a defect. */
export async function failedCases(create: StoreFactory): Promise<readonly string[]> {
  const failed: string[] = [];
  for (const [name, run] of [...cases, ...durableCases]) {
    try {
      await run(create);
    } catch {
      failed.push(name);
    }
  }
  return failed;
}

/** Register the conformance tests of one session state. `durable` says whether its leases have a commit. */
export function testSessionStore(store: string, durable: boolean, create: StoreFactory): void {
  test.each([...cases, ...(durable ? durableCases : volatileCases)])(store + ': %s', async (_name, run) => {
    await run(create);
    expect.hasAssertions();
  });
}
