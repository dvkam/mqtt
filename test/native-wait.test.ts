import { getEventListeners } from 'node:events';
import { afterEach, expect, test, vi } from 'vitest';
import { createTransportClient } from '../src/portableClient.js';
import { NativeDrain } from '../src/nativeDrain.js';
import { acknowledge, exchangeBroker, settle } from './experiments/exchange-broker.js';

afterEach(() => {
  vi.useRealTimers();
});

function fixture(receiveMaximum = 4, aliasMaximum = 0) {
  let buffered = 0;
  let wake: (() => void) | undefined;
  const broker = exchangeBroker({
    connack: () => ({ receiveMaximum, topicAliasMaximum: aliasMaximum }),
    buffered: () => buffered,
    onDrain(listener) {
      expect(wake).toBeUndefined();
      wake = listener;
      return () => {
        wake = undefined;
      };
    },
  });
  const opening = createTransportClient(broker.transport, {
    clientId: 'native',
    outboundTopicAliasMaximum: aliasMaximum,
    keepAlive: 0,
    maxBufferedBytes: 64,
    reservedControlBytes: 16,
    maxWaitingPublishes: 2,
    maxPendingPublishes: 4,
  }).connect();
  return {
    broker,
    opening,
    listening: () => wake !== undefined,
    set(this: void, value: number) {
      buffered = value;
    },
    drain(this: void, value: number) {
      buffered = value;
      wake?.();
    },
  };
}

test('drain admits the oldest waiter that fits and leaves the control reserve free', async () => {
  const { opening, broker, set, drain, listening } = fixture();
  const client = await opening;
  set(48);
  const first = client.publish('a', 'x'.repeat(40), { qos: 1, wait: true });
  const second = client.publish('b', '', { wait: true });
  await expect(client.publish('c', '', { wait: true })).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
  expect(listening()).toBe(true);
  await client.ping();
  drain(1);
  await settle();
  expect(broker.sent(0)).toEqual(['pingreq']);
  drain(0);
  await settle();
  expect(broker.sent(0)).toEqual(['pingreq', 'publish a qos 1 id 1', 'publish b qos 0 id undefined']);
  broker.connection(0).deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await Promise.all([first, second]);
  expect(listening()).toBe(false);
  await client.disconnect();
});

test('a QoS 0 publish without options cannot pass a write that was deferred at dispatch', async () => {
  const { opening, broker, set, drain } = fixture(1);
  const client = await opening;
  const first = client.publish('a', '', { qos: 1, wait: true });
  const second = client.publish('b', 'x'.repeat(30), { qos: 1, wait: true });
  set(48);
  broker.connection(0).deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await first;
  await settle();
  // The small packet would fit now. The larger one that was dispatched before it still waits for the drain.
  set(30);
  await expect(client.publish('c', '')).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
  drain(0);
  await settle();
  expect(broker.sent(0)).toEqual(['publish a qos 1 id 1', 'publish b qos 1 id 2']);
  broker.connection(0).deliver({ cmd: 'puback', messageId: 2, reasonCode: 0 });
  await second;
  await client.disconnect();
});

test('abort and disconnect remove native waiters without dispatch', async () => {
  const { opening, broker, set, drain, listening } = fixture();
  const client = await opening;
  set(48);
  const controller = new AbortController();
  const aborted = client.publish('a', '', { qos: 2, wait: true, signal: controller.signal });
  controller.abort();
  await expect(aborted).rejects.toBe(controller.signal.reason);
  expect(listening()).toBe(false);
  const waiting = client.publish('b', '', { qos: 1, wait: true });
  const close = client.disconnect({ drain: true });
  await expect(waiting).rejects.toMatchObject({ code: 'ERR_MQTT_CLOSING' });
  drain(0);
  await close;
  expect(listening()).toBe(false);
  expect(broker.sent(0)).toEqual(['disconnect']);
});

test('rejects publications larger than the native allowance and invalid observations', async () => {
  const { opening, set, listening } = fixture();
  const client = await opening;
  for (const buffered of [0, 48]) {
    set(buffered);
    await expect(client.publish('a', 'x'.repeat(41), { qos: 1, wait: true })).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
  }
  set(Number.NaN);
  await expect(client.publish('a', '', { wait: true })).rejects.toThrow('invalid buffered byte count');
  expect(listening()).toBe(false);
  set(0);
  await client.disconnect();
});

test('a write that waited for broker quota observes the native budget again at dispatch', async () => {
  const { opening, broker, set, drain } = fixture(1);
  const client = await opening;
  const first = client.publish('a', '', { qos: 1, wait: true });
  const second = client.publish('b', '', { qos: 1, wait: true });
  set(48);
  broker.connection(0).deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await first;
  await settle();
  expect(broker.sent(0)).toEqual(['publish a qos 1 id 1']);
  drain(0);
  await settle();
  expect(broker.sent(0)).toEqual(['publish a qos 1 id 1', 'publish b qos 1 id 2']);
  broker.connection(0).deliver({ cmd: 'puback', messageId: 2, reasonCode: 0 });
  await second;
  await client.disconnect();
});

test('a writer without a drain event uses one timer while blocked and releases it on failure', async () => {
  vi.useFakeTimers();
  let buffered = 0;
  const broker = exchangeBroker({ buffered: () => buffered, answer: acknowledge });
  const client = await createTransportClient(broker.transport, {
    clientId: 'timer',
    maxBufferedBytes: 64,
    reservedControlBytes: 16,
    keepAlive: 0,
  }).connect();
  expect(vi.getTimerCount()).toBe(0);
  buffered = 48;
  const first = client.publish('a', '', { wait: true, qos: 2 });
  const second = client.publish('b', '', { wait: true, qos: 1 });
  await settle();
  expect(vi.getTimerCount()).toBe(1);
  buffered = 0;
  await vi.advanceTimersByTimeAsync(10);
  await Promise.all([first, second]);
  // The timer of the operations stays set for the next one.
  expect(vi.getTimerCount()).toBe(1);
  buffered = 48;
  const pending = client.publish('c', '', { wait: true });
  broker.connection(0).end();
  await expect(pending).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  expect(vi.getTimerCount()).toBe(0);
});

test('a drain notification cannot spend bytes used before the waiter runs', async () => {
  const { opening, broker, set, drain, listening } = fixture();
  const client = await opening;
  set(48);
  const controller = new AbortController();
  const waiting = client.publish('a', '', { wait: true, qos: 2, signal: controller.signal });
  await settle();
  drain(0);
  set(48);
  await settle();
  expect(broker.sent(0)).toEqual([]);
  expect(listening()).toBe(true);
  controller.abort();
  await expect(waiting).rejects.toBe(controller.signal.reason);
  drain(0);
  await client.disconnect();
  expect(broker.sent(0)).toEqual(['disconnect']);
});

test('a write delayed after dispatch cannot follow DISCONNECT', async () => {
  const { opening, broker, set, drain, listening } = fixture(1);
  const client = await opening;
  const first = client.publish('a', '', { qos: 1, wait: true });
  const second = client.publish('b', '', { qos: 1, wait: true }).catch((reason: unknown) => reason);
  set(48);
  broker.connection(0).deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await first;
  await settle();
  expect(listening()).toBe(true);
  await client.disconnect({ drain: false });
  expect(await second).toMatchObject({ code: 'ERR_MQTT_CLOSING' });
  drain(0);
  await settle();
  expect(listening()).toBe(false);
  expect(broker.sent(0)).toEqual(['publish a qos 1 id 1', 'disconnect']);
});

test('a burst held back by broker quota keeps its write order across native drains', async () => {
  let buffered = 0;
  let wake: (() => void) | undefined;
  const broker = exchangeBroker({
    connack: () => ({ receiveMaximum: 2 }),
    buffered: () => buffered,
    onDrain(listener) {
      wake = listener;
      return () => {
        wake = undefined;
      };
    },
    answer({ cmd, topic }) {
      if (cmd === 'publish' && topic === 'c') buffered = 48;
      return undefined;
    },
  });
  const client = await createTransportClient(broker.transport, {
    clientId: 'native-order',
    maxBufferedBytes: 64,
    reservedControlBytes: 16,
  }).connect();
  const pending = ['a', 'b', 'c', 'd'].map(async (topic) => client.publish(topic, '', { qos: 1, wait: true }));
  const peer = broker.connection(0);
  buffered = 48;
  for (const messageId of [1, 2]) peer.deliver({ cmd: 'puback', messageId, reasonCode: 0 });
  await settle();
  expect(broker.sent(0)).toEqual(['publish a qos 1 id 1', 'publish b qos 1 id 2']);
  for (const messageId of [3, 4]) {
    buffered = 0;
    wake?.();
    await settle();
    expect(broker.sent(0)).toHaveLength(messageId);
    peer.deliver({ cmd: 'puback', messageId, reasonCode: 0 });
  }
  await Promise.all(pending);
  expect(broker.sent(0).slice(2)).toEqual(['publish c qos 1 id 3', 'publish d qos 1 id 4']);
  expect(wake).toBeUndefined();
  await client.disconnect();
});

test('a cancellation while the writer reports its queue cannot take the next place', async () => {
  const controller = new AbortController();
  let saturated = false;
  let wake: (() => void) | undefined;
  let cancel = false;
  const broker = exchangeBroker({
    buffered() {
      if (cancel) controller.abort();
      return saturated ? 48 : 0;
    },
    onDrain(listener) {
      wake = listener;
      return () => {
        wake = undefined;
      };
    },
  });
  const client = await createTransportClient(broker.transport, {
    clientId: 'native-abort',
    maxBufferedBytes: 64,
    reservedControlBytes: 16,
  }).connect();
  saturated = true;
  const first = client.publish('a', '', { wait: true, signal: controller.signal });
  const next = client.publish('b', '', { wait: true });
  await settle();
  saturated = false;
  cancel = true;
  wake?.();
  await settle();
  await expect(first).rejects.toBe(controller.signal.reason);
  await next;
  expect(broker.sent(0)).toEqual(['publish b qos 0 id undefined']);
  await client.disconnect();
});

test('a session end inside a delayed write leaves that write in charge of its bytes', async () => {
  let wake: (() => void) | undefined;
  const drain = new NativeDrain(
    () => true,
    (listener) => {
      wake = listener;
      return () => {
        wake = undefined;
      };
    },
  );
  const held = Promise.withResolvers<void>();
  let released = false;
  const write = drain
    .defer(1, {}, async () => {
      drain.stop(new Error('closed'));
      await held.promise;
    })
    .finally(() => {
      released = true;
    });
  wake?.();
  await settle();
  expect(released).toBe(false);
  held.resolve();
  await write;
  expect(released).toBe(true);
});

test('cancellation inside onDrain releases the listener that registration returns', async () => {
  const controller = new AbortController();
  let saturated = false;
  let listening = false;
  const broker = exchangeBroker({
    buffered: () => (saturated ? 48 : 0),
    onDrain() {
      listening = true;
      controller.abort();
      return () => {
        listening = false;
      };
    },
  });
  const client = await createTransportClient(broker.transport, {
    clientId: 'native-registration',
    maxBufferedBytes: 64,
    reservedControlBytes: 16,
  }).connect();
  saturated = true;
  await expect(client.publish('a', '', { wait: true, signal: controller.signal })).rejects.toMatchObject({ name: 'AbortError' });
  const retained = listening;
  saturated = false;
  await client.disconnect();
  expect(retained).toBe(false);
});

test('a drop between the last byte count and onDrain registration wakes the waiter', async () => {
  let saturated = false;
  const broker = exchangeBroker({
    buffered: () => (saturated ? 48 : 0),
    onDrain() {
      saturated = false;
      return () => {};
    },
  });
  const client = await createTransportClient(broker.transport, {
    clientId: 'native-drop',
    maxBufferedBytes: 64,
    reservedControlBytes: 16,
  }).connect();
  saturated = true;
  const controller = new AbortController();
  const sent = client.publish('a', '', { wait: true, signal: controller.signal }).catch((reason: unknown) => reason);
  await settle();
  controller.abort();
  const outcome = await sent;
  await client.disconnect();
  expect(broker.sent(0)).toEqual(['publish a qos 0 id undefined', 'disconnect']);
  expect(outcome).toBeUndefined();
});

test.each([1, 2] as const)('a bad counter before a deferred QoS %i write leaves the session usable', async (qos) => {
  const { opening, broker, set, drain, listening } = fixture(1, qos === 2 ? 1 : 0);
  const client = await opening;
  const first = client.publish('a', '', { qos: 1 });
  const blocked = client.publish('delayed-topic', '', { qos, wait: true });
  set(48);
  broker.connection(0).deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await first;
  await settle();
  expect(listening()).toBe(true);
  drain(Number.NaN);
  await expect(blocked).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY', fatal: false });
  expect(listening()).toBe(false);
  set(0);
  await client.ping();
  const next = client.publish('c', '', { qos: 1 });
  await settle();
  expect(broker.sent(0)).toEqual(['publish a qos 1 id 1', 'pingreq', 'publish c qos 1 id 3']);
  broker.connection(0).deliver({ cmd: 'puback', messageId: 3, reasonCode: 0 });
  await next;
  await client.disconnect();
});

test.each(['any', 'addEventListener'] as const)(
  'a session end during AbortSignal %s leaves no waiter behind a held write',
  async (step) => {
    const broker = exchangeBroker({ hold: (packet) => packet.cmd === 'publish' });
    const client = await createTransportClient(broker.transport, {
      clientId: 'native-end-registration',
      maxPendingPublishes: 1,
    }).connect();
    const first = client.publish('a', '', { qos: 1 }).catch((reason: unknown) => reason);
    const controller = new AbortController();
    const register = controller.signal.addEventListener.bind(controller.signal);
    if (step === 'addEventListener')
      Object.defineProperty(controller.signal, 'addEventListener', {
        get() {
          broker.connection(0).end();
          return register;
        },
      });
    const observe = vi.spyOn(AbortSignal, 'any').mockImplementationOnce(() => {
      if (step === 'any') broker.connection(0).end();
      return controller.signal;
    });
    let result: unknown;
    try {
      const waiting = client.publish('b', '', { wait: true, signal: controller.signal }).catch((reason: unknown) => reason);
      await settle();
      result = await Promise.race([waiting, Promise.resolve('pending')]);
    } finally {
      observe.mockRestore();
      broker.releaseWrites();
      await first;
    }
    expect(result).toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
    expect(getEventListeners(controller.signal, 'abort')).toHaveLength(0);
  },
);
