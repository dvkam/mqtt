import { setImmediate as turn } from 'node:timers/promises';
import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { encodePacket } from '../src/codec.js';
import {
  createTransportClient,
  MqttError,
  subscribeMany,
  type ByteClientOptions,
  type ClientSession,
  type SubscribeOptions,
} from '../src/portableClient.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { exchangeBroker, settle, type ExchangeScript } from './experiments/exchange-broker.js';

const encoder = new TextEncoder();
const unhandled: unknown[] = [];
const collect = (reason: unknown) => {
  unhandled.push(reason);
};

beforeEach(() => {
  unhandled.length = 0;
  process.on('unhandledRejection', collect);
});

afterEach(() => {
  process.off('unhandledRejection', collect);
});

async function connect(options: ReadonlyDeep<Partial<ByteClientOptions>> = {}, script: Readonly<ExchangeScript> = {}) {
  const peer = exchangeBroker(script);
  const received: string[] = [];
  const onSessionEnd = vi.fn<(event: unknown) => void>();
  const session = await createTransportClient(peer.transport, {
    clientId: 'many',
    onMessage(message) {
      received.push('options ' + message.topic);
    },
    onSessionEnd,
    ...options,
  }).connect();
  const remote = peer.connection(0);
  const suback = (messageId: number, granted: readonly number[]) => {
    remote.deliverBytes([...encodePacket({ cmd: 'suback', messageId, granted })]);
  };
  return { peer, session, received, onSessionEnd, remote, suback };
}

type Remote = Awaited<ReturnType<typeof connect>>['remote'];

const subscribes = (remote: ReadonlyDeep<Pick<Remote, 'packets'>>) => remote.packets.filter((packet) => packet.cmd === 'subscribe');

function publish(topic: string, identifiers: readonly number[], qos: 0 | 1 = 0): number[] {
  const payload = encoder.encode(topic);
  return [
    ...(qos === 1
      ? encodePacket({ cmd: 'publish', topic, payload, subscriptionIdentifiers: identifiers, qos, messageId: 1 })
      : encodePacket({ cmd: 'publish', topic, payload, subscriptionIdentifiers: identifiers })),
  ];
}

function identifier(remote: ReadonlyDeep<Pick<Remote, 'packets'>>, index: number): number {
  const packet = subscribes(remote)[index];
  return packet?.subscriptionIdentifier ?? 0;
}

test('a transport that ends during the first write leaves no rejection unobserved', async () => {
  let remote: Remote | undefined;
  const { session, remote: connection } = await connect(
    {},
    {
      withholdSuback: () => true,
      answer(packet) {
        if (packet.cmd === 'subscribe') remote?.end();
        return undefined;
      },
    },
  );
  remote = connection;
  await expect(subscribeMany(session, ['a', 'b', 'c'], { onMessage() {} })).rejects.toMatchObject({
    code: 'ERR_MQTT_TRANSPORT',
  });
  await turn();
  expect(unhandled).toEqual([]);
});

test('a call that does not fit keeps the QoS of a subscription that waits for its SUBACK', async () => {
  const { session, remote, suback, onSessionEnd } = await connect(
    { maxPendingSubscriptions: 2 },
    { connack: () => ({ maximumQoS: 0 }), withholdSuback: () => true },
  );
  const delivered: string[] = [];
  const onMessage = (message: Readonly<{ topic: string }>) => {
    delivered.push(message.topic);
  };
  const held = session.subscribe('held', { qos: 1, onMessage });
  const rejected = subscribeMany(session, ['a', 'b'], { qos: 1, onMessage }).catch((error: unknown) => error);
  await settle();
  // MQTT 5 section 3.2.2.3.4 lets the broker deliver at the QoS that the client asked for before the SUBACK.
  remote.deliverBytes(publish('held', [identifier(remote, 0)], 1));
  await settle();
  expect(delivered).toEqual(['held']);
  expect(onSessionEnd).not.toHaveBeenCalled();
  for (const [index, packet] of subscribes(remote).entries()) suback(packet.messageId, [index === 0 ? 1 : 0]);
  await held;
  expect(await rejected).toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
  // A subscription after the refused call is counted as before.
  const later = session.subscribe('later', { qos: 1, onMessage });
  await settle();
  remote.deliverBytes(publish('later', [identifier(remote, 2)], 1));
  await settle();
  expect(delivered).toEqual(['held', 'later']);
  suback(subscribes(remote)[2]?.messageId ?? 0, [1]);
  await later;
  expect(onSessionEnd).not.toHaveBeenCalled();
  await session.disconnect();
});

test('the outcomes name the filters that were sent, also when the caller changes its array', async () => {
  const { session, remote, suback } = await connect({}, { withholdSuback: () => true });
  const filters = ['a', 'b'];
  const outcomes = subscribeMany(session, filters);
  filters.splice(0, 2, 'other');
  await settle();
  const [packet] = subscribes(remote);
  expect(packet?.topics).toEqual(['a', 'b']);
  suback(packet?.messageId ?? 0, [0, 0x87]);
  await expect(outcomes).resolves.toMatchObject([
    { topic: 'a', result: { reasonCode: 0 } },
    { topic: 'b', error: { code: 'ERR_MQTT_REFUSED', reasonCode: 0x87 } },
  ]);
  await session.disconnect();
});

/** Options whose `field` gives `first` on the first read and `second` afterwards, with the count of reads. */
function changing(field: keyof SubscribeOptions, first: unknown, second: unknown, qos: 0 | 1) {
  let reads = 0;
  const options: SubscribeOptions = { qos };
  Object.defineProperty(options, field, {
    enumerable: true,
    get() {
      reads++;
      return reads === 1 ? first : second;
    },
  });
  return { options, reads: () => reads };
}

const handler = () => {};

test.each([
  ['subscribe', 'onMessage', handler, undefined, 'a', 1, undefined],
  ['subscribe', 'onMessage', undefined, handler, 'a', 1, 'QoS 1 subscription requires onMessage'],
  ['subscribe', 'noLocal', true, false, '$share/g/a', 0, 'A shared MQTT subscription cannot set noLocal'],
  ['subscribe', 'retainHandling', 3, 0, 'a', 0, 'MQTT subscription retainHandling must be 0, 1 or 2'],
  ['subscribeMany', 'onMessage', handler, undefined, 'a', 1, undefined],
  ['subscribeMany', 'onMessage', undefined, handler, 'a', 1, 'QoS 1 subscription requires onMessage'],
  ['subscribeMany', 'noLocal', true, false, '$share/g/a', 0, 'A shared MQTT subscription cannot set noLocal'],
  ['subscribeMany', 'retainHandling', 3, 0, 'a', 0, 'MQTT subscription retainHandling must be 0, 1 or 2'],
] as const)('%s reads %s once and checks the value it sends', async (call, field, first, second, topic, qos, message) => {
  const { session, remote } = await connect({ onMessage: undefined });
  const { options, reads } = changing(field, first, second, qos);
  const result =
    call === 'subscribe'
      ? session.subscribe(topic, options).catch((error: unknown) => error)
      : subscribeMany(session, [topic], options).catch((error: unknown) => error);
  const outcome: unknown = await result;
  const granted = call === 'subscribe' ? { grantedQos: qos } : [{ topic, result: { grantedQos: qos } }];
  // An error is compared by its code and by whether its message names the problem.
  expect(outcome instanceof MqttError ? [outcome.code, outcome.message.includes(message ?? '')] : outcome).toMatchObject(
    message === undefined ? granted : ['ERR_MQTT_INVALID_ARGUMENT', true],
  );
  expect(subscribes(remote)).toHaveLength(message === undefined ? 1 : 0);
  expect(reads()).toBe(1);
  expect(session.status().state).toBe('active');
  await expect(session.subscribe('later')).resolves.toMatchObject({ reasonCode: 0 });
  await session.disconnect();
});

test('an unsubscribe from the diagnostic of the first SUBSCRIBE does not take the handler of a later one', async () => {
  let session: ClientSession | undefined;
  let nested: Promise<unknown> | undefined;
  let remote: Remote | undefined;
  const local: string[] = [];
  const connected = await connect(
    {
      onDiagnostic(event) {
        if (event.kind === 'packet' && event.direction === 'outbound' && event.command === 'subscribe' && nested === undefined)
          nested = session?.unsubscribe('b');
      },
    },
    {
      answer(packet) {
        if (packet.cmd === 'unsubscribe' && packet.messageId !== undefined) {
          const { messageId } = packet;
          queueMicrotask(() => {
            remote?.deliverBytes([...encodePacket({ cmd: 'unsuback', messageId, granted: [0] })]);
          });
        }
        return undefined;
      },
    },
  );
  ({ session, remote } = connected);
  await subscribeMany(connected.session, ['a', 'b'], {
    onMessage(message) {
      local.push('local ' + message.topic);
    },
  });
  await nested;
  // The broker saw SUBSCRIBE a, UNSUBSCRIBE b and SUBSCRIBE b, so b is subscribed with its handler.
  expect(connected.remote.packets.slice(1).map((packet) => [packet.cmd, 'topics' in packet ? packet.topics : []])).toEqual([
    ['subscribe', ['a']],
    ['unsubscribe', ['b']],
    ['subscribe', ['b']],
  ]);
  connected.remote.deliverBytes(publish('b', [identifier(connected.remote, 1)]));
  await settle();
  expect(local).toEqual(['local b']);
  expect(connected.received).toEqual([]);
  await connected.session.disconnect();
});

test('a wrapper that replaces subscribe() gets every filter, and a copy that keeps it sends one SUBSCRIBE', async () => {
  const { session, remote } = await connect();
  const wrapped: ClientSession = {
    ...session,
    subscribe: async (topic, options) => session.subscribe('prefix/' + topic, options),
  };
  await expect(subscribeMany(wrapped, ['a', 'b'])).resolves.toMatchObject([{ topic: 'a' }, { topic: 'b' }]);
  await subscribeMany({ ...session }, ['c', 'd']);
  expect(subscribes(remote).map((packet) => packet.topics)).toEqual([['prefix/a'], ['prefix/b'], ['c', 'd']]);
  await session.disconnect();
});

test('subscribe() settles before a ping that follows its SUBACK, as separate exchanges do', async () => {
  const { session, suback } = await connect({}, { withholdSuback: () => true });
  const events: string[] = [];
  const subscribed = session.subscribe('a').then(() => events.push('subscribe'));
  suback(1, [0]);
  const pinged = session.ping().then(() => events.push('ping'));
  await Promise.all([subscribed, pinged]);
  expect(events).toEqual(['subscribe', 'ping']);
  await session.disconnect();
});

const notFilters: readonly unknown[] = [['a', 'b'], ['a'], [], undefined, null, 123, {}, new Set(['a']), new String('a')];

test.each(['subscribe', 'unsubscribe'] as const)(
  '%s() refuses every value that is no string as main does, sends nothing and holds no place',
  async (method) => {
    const { session, remote } = await connect({ maxPendingSubscriptions: 1 });
    for (const value of notFilters) {
      // A JavaScript caller can pass any value.
      const call: unknown = Reflect.apply(session[method], session, [value]);
      await expect(call).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT', message: 'Invalid MQTT topic filter' });
    }
    expect(remote.packets.filter((packet) => packet.cmd === 'subscribe' || packet.cmd === 'unsubscribe')).toEqual([]);
    await expect(session.subscribe('after')).resolves.toMatchObject({ reasonCode: 0 });
    await session.disconnect();
  },
);

test('a fatal refusal ends the session, and a pending or later call with a handler rejects with it unchanged', async () => {
  let session: ClientSession | undefined;
  const connected = await connect(
    {
      // A handler that rethrows a refusal ends the session with a fatal copy of it.
      async onMessage() {
        await session?.subscribe('deny');
      },
    },
    { suback: (topic, qos) => (topic === 'deny' ? 0x87 : qos), withholdSuback: (topic) => topic !== 'deny' },
  );
  ({ session } = connected);
  const pending = subscribeMany(connected.session, ['a', 'b'], { onMessage() {} }).catch((error: unknown) => error);
  await settle();
  connected.remote.deliverBytes([...encodePacket({ cmd: 'publish', topic: 'other', payload: encoder.encode('x') })]);
  const failure: unknown = await pending;
  expect(failure).toMatchObject({ code: 'ERR_MQTT_REFUSED', fatal: true, reasonCode: 0x87 });
  expect(connected.session.status().state).toBe('ended');
  await expect(subscribeMany(connected.session, ['later'], { onMessage() {} })).rejects.toBe(failure);
});

test('a refusal from another copy of the package is an outcome, and other errors reject as they are', async () => {
  const { session } = await connect();
  // Another copy has its own MqttError class, so its errors are no instance of this one.
  const foreign = Object.assign(new Error('MQTT acknowledgment refused'), {
    code: 'ERR_MQTT_REFUSED',
    fatal: false,
    reasonCode: 0x87,
  });
  const fatal = Object.assign(new Error('MQTT acknowledgment refused'), { code: 'ERR_MQTT_REFUSED', fatal: true });
  const shaped = { code: 'ERR_MQTT_REFUSED', fatal: false };
  const failing = (error: unknown): ClientSession => ({
    ...session,
    async subscribe(topic) {
      await settle();
      if (topic === 'deny') throw error;
      return { grantedQos: 0, reasonCode: 0 };
    },
  });
  const outcomes = await subscribeMany(failing(foreign), ['ok', 'deny']);
  expect(outcomes).toMatchObject([{ topic: 'ok', result: { reasonCode: 0 } }, { topic: 'deny' }]);
  expect(outcomes[1] !== undefined && 'error' in outcomes[1] ? outcomes[1].error : undefined).toBe(foreign);
  await expect(subscribeMany(failing(fatal), ['ok', 'deny'])).rejects.toBe(fatal);
  await expect(subscribeMany(failing(shaped), ['ok', 'deny'])).rejects.toBe(shaped);
  await session.disconnect();
});
