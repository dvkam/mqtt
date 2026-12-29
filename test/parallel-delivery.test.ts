import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { parallel } from '../src/delivery.js';
import { createSessionState, createTransportClient, type SessionEnd } from '../src/portableClient.js';
import { acknowledge, exchangeBroker, settle, type Delivery } from './experiments/exchange-broker.js';

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
});

afterEach(() => {
  vi.useRealTimers();
});

function publish(messageId: number, qos: 1 | 2 = 1, dup = false): Delivery {
  return { cmd: 'publish', topic: 'in', payload: 'x', qos, messageId, dup };
}

function release(messageId: number): Delivery {
  return { cmd: 'pubrel', messageId, reasonCode: 0 };
}

function handlers() {
  const calls: number[] = [];
  const pending = new Map<number, PromiseWithResolvers<void>>();
  return {
    calls,
    async onMessage(this: void, { messageId = 0 }: Readonly<{ messageId?: number }>) {
      calls.push(messageId);
      if (messageId === 0) return;
      const call = Promise.withResolvers<void>();
      pending.set(messageId, call);
      await call.promise;
    },
    async finish(this: void, id: number, error?: Readonly<Error>) {
      const call = pending.get(id);
      if (!call) throw new Error('No handler for ' + String(id));
      pending.delete(id);
      if (error) call.reject(error);
      else call.resolve();
      await vi.advanceTimersByTimeAsync(0);
    },
  };
}

test('the policy validates the count and connect rejects a forged policy or a count beyond the window before open', async () => {
  for (const n of [0, -1, 1.5, 65_536, Number.NaN, Number.POSITIVE_INFINITY])
    expect(() => parallel(n)).toThrow(expect.objectContaining({ code: 'ERR_MQTT_INVALID_ARGUMENT' }));
  const peer = exchangeBroker();
  for (const delivery of [parallel(17), parallel(65_535), { ...parallel(2) }])
    await expect(createTransportClient(peer.transport, { clientId: 'p', delivery }).connect()).rejects.toMatchObject({
      code: 'ERR_MQTT_INVALID_ARGUMENT',
    });
  expect(peer.connections).toEqual([]);
  const client = await createTransportClient(peer.transport, {
    clientId: 'p',
    delivery: parallel(65_535),
    receiveMaximum: 65_535,
  }).connect();
  await client.disconnect();
});

test.each([1, 2])(
  'parallel(%i) keeps coalesced deliveries until activation, and a slot is free during the PUBACK write',
  async (n) => {
    const peer = exchangeBroker({
      answer: ({ cmd }) => (cmd === 'connect' ? [publish(1), publish(2)] : undefined),
      hold: ({ cmd }) => cmd === 'puback',
    });
    const { onMessage, calls, finish } = handlers();
    const session = await createTransportClient(peer.transport, { clientId: 'p', delivery: parallel(n), onMessage }).connect();
    expect(calls).toEqual(n === 1 ? [1] : [1, 2]);
    await finish(1);
    expect(calls).toEqual([1, 2]);
    await finish(2);
    peer.releaseWrites();
    await session.disconnect();
  },
);

test('four handlers can finish in reverse, and their PUBACKs leave in arrival order in one write', async () => {
  const peer = exchangeBroker({ hold: ({ cmd, messageId }) => cmd === 'puback' && messageId === 1 });
  const { onMessage, calls, finish } = handlers();
  const session = await createTransportClient(peer.transport, {
    clientId: 'p',
    receiveMaximum: 8,
    delivery: parallel(4),
    async onMessage(message) {
      const work = onMessage(message);
      if (message.qos !== 0) message.messageId = 99;
      await work;
    },
  }).connect();
  const wire = peer.connection(0);
  for (let id = 8; id > 0; id--) wire.deliver(publish(id));
  expect(calls).toEqual([8, 7, 6, 5]);
  for (const id of [5, 6, 7, 4, 3, 2, 1]) await finish(id);
  expect(calls).toEqual([8, 7, 6, 5, 4, 3, 2, 1]);
  expect(wire.frames).toEqual([]);
  await finish(8);
  const first = [8, 7, 6, 5, 4, 3, 2, 1].flatMap((id) => [0x40, 2, 0, id]);
  expect(wire.frames).toEqual([first]);
  wire.deliver(publish(9));
  await finish(9);
  expect(wire.frames).toHaveLength(1);
  peer.releaseWrites();
  await vi.advanceTimersByTimeAsync(0);
  expect(wire.frames).toEqual([first, [0x40, 2, 0, 9]]);
  await session.disconnect();
});

test('a ninth publication exceeds a window of eight even with seven handlers finished', async () => {
  const peer = exchangeBroker();
  const { onMessage, calls, finish } = handlers();
  const ends: SessionEnd[] = [];
  await createTransportClient(peer.transport, {
    clientId: 'p',
    receiveMaximum: 8,
    delivery: parallel(4),
    onMessage,
    onSessionEnd(event) {
      ends.push(event);
    },
  }).connect();
  const wire = peer.connection(0);
  for (let id = 1; id <= 8; id++) wire.deliver(publish(id));
  for (let id = 2; id <= 8; id++) await finish(id);
  wire.deliver(publish(9));
  await finish(1);
  expect(calls).toHaveLength(8);
  expect(ends).toMatchObject([{ kind: 'error', error: { code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x93 } }]);
  expect(wire.frames).toEqual([[0xe0, 1, 0x93]]);
});

test('the two levels share one writer while QoS 0, subscriptions, ping, PUBCOMP and outbound work proceed', async () => {
  const peer = exchangeBroker({ answer: acknowledge });
  const { onMessage, calls, finish } = handlers();
  const session = await createTransportClient(peer.transport, { clientId: 'p', delivery: parallel(2), onMessage }).connect();
  const wire = peer.connection(0);
  wire.deliver(publish(1, 2));
  await finish(1);
  wire.deliver(publish(2));
  wire.deliver(publish(3, 2));
  wire.deliver(publish(3, 2, true));
  wire.deliver(publish(4));
  wire.deliver(release(1));
  wire.deliver({ cmd: 'publish', topic: 'zero', payload: 'x' });
  await session.ping();
  await session.subscribe('next');
  await session.publish('out', 'x', { qos: 2 });
  await finish(3);
  await finish(4);
  expect(calls).toEqual([1, 2, 3, 0, 4]);
  expect(peer.sent(0)).toContain('pubcomp 1');
  expect(wire.frames.filter(([b]) => b === 0x40 || b === 0x50)).toHaveLength(1);
  await finish(2);
  expect(peer.sent(0).slice(-3)).toEqual(['puback 2', 'pubrec 3', 'puback 4']);
  await session.disconnect();
});

test('PUBREC does not release credit before PUBCOMP, and a duplicate occupies no second place', async () => {
  const peer = exchangeBroker();
  const { onMessage, finish } = handlers();
  await createTransportClient(peer.transport, { clientId: 'p', delivery: parallel(2), receiveMaximum: 2, onMessage }).connect();
  const wire = peer.connection(0);
  wire.deliver(publish(1, 2));
  wire.deliver(publish(1, 2, true));
  wire.deliver(publish(2, 2));
  await finish(1);
  await finish(2);
  wire.deliver(publish(3));
  await settle();
  expect(wire.frames).toEqual([
    [0x50, 2, 0, 1],
    [0x50, 2, 0, 2],
    [0xe0, 1, 0x93],
  ]);
});

test.each([false, true])('a repeated PUBREC waits its turn and expires at PUBREL (released %s)', async (released) => {
  const peer = exchangeBroker();
  const { onMessage, finish } = handlers();
  const session = await createTransportClient(peer.transport, { clientId: 'p', delivery: parallel(2), onMessage }).connect();
  const wire = peer.connection(0);
  wire.deliver(publish(1, 2));
  await finish(1);
  wire.deliver(publish(2, 2));
  wire.deliver(publish(1, 2, true));
  wire.deliver(publish(1, 2, true));
  if (released) {
    wire.deliver(release(1));
    await settle();
    wire.deliver(publish(1, 2));
  }
  await settle();
  expect(peer.sent(0)).toEqual(released ? ['pubrec 1', 'pubcomp 1'] : ['pubrec 1']);
  await finish(2);
  expect(peer.sent(0)).toEqual(released ? ['pubrec 1', 'pubcomp 1', 'pubrec 2'] : ['pubrec 1', 'pubrec 2', 'pubrec 1']);
  if (released) await finish(1);
  await session.disconnect();
});

test('two outcomes from earlier handlers reach their own resumed deliveries in either order', async () => {
  const peer = exchangeBroker({ connack: (attempt) => ({ sessionPresent: attempt > 1 }) });
  const { onMessage, calls, finish } = handlers();
  const options = {
    clientId: 'p',
    sessionExpiryInterval: 60,
    sessionState: createSessionState(),
    delivery: parallel(2),
    onMessage,
  };
  await createTransportClient(peer.transport, options).connect();
  const first = peer.connection(0);
  first.deliver(publish(1, 2));
  first.deliver(publish(2, 2));
  first.end();
  await settle();
  const next = await createTransportClient(peer.transport, { ...options, cleanStart: false }).connect();
  const resumed = peer.connection(1);
  resumed.deliver(publish(1, 2, true));
  resumed.deliver(publish(2, 2, true));
  await finish(2);
  expect(peer.sent(1)).toEqual([]);
  await finish(1, new Error('retry'));
  expect(calls).toEqual([1, 2, 1]);
  await finish(1);
  expect(peer.sent(1)).toEqual(['pubrec 1', 'pubrec 2']);
  expect(peer.sent(0)).toEqual([]);
  await next.disconnect();
});

test('each waiting message keeps its subscription handler across replacement', async () => {
  const peer = exchangeBroker({ connack: () => ({ subscriptionIdentifiersAvailable: false }) });
  const { onMessage, calls, finish } = handlers();
  const next: string[] = [];
  const session = await createTransportClient(peer.transport, { clientId: 'p', delivery: parallel(2) }).connect();
  await session.subscribe('in', { qos: 2, onMessage });
  const wire = peer.connection(0);
  wire.deliver(publish(1));
  wire.deliver(publish(2, 2));
  wire.deliver(publish(3));
  await session.subscribe('in', { qos: 2, onMessage: ({ topic }) => next.push(topic) });
  wire.deliver(publish(4, 2));
  await finish(2);
  await finish(3);
  expect(calls).toEqual([1, 2, 3]);
  expect(next).toEqual(['in']);
  await finish(1);
  expect(peer.sent(0).slice(-4)).toEqual(['puback 1', 'pubrec 2', 'puback 3', 'pubrec 4']);
  await session.disconnect();
});

test.each(['handler', 'timeout', 'write', 'close'])('no later success reply follows a failure or close (%s)', async (cause) => {
  const peer = exchangeBroker({
    fail: ({ cmd }) => (cause === 'write' && cmd === 'puback' ? new Error('write failed') : undefined),
  });
  const { onMessage, calls, finish } = handlers();
  const ends: SessionEnd[] = [];
  const session = await createTransportClient(peer.transport, {
    clientId: 'p',
    delivery: parallel(2),
    onMessage,
    handlerTimeoutMs: 100,
    onSessionEnd(event) {
      ends.push(event);
    },
  }).connect();
  const wire = peer.connection(0);
  wire.deliver(publish(1));
  wire.deliver(publish(2, 2));
  wire.deliver(publish(3));
  if (cause === 'handler') await finish(2, new Error('failed'));
  else if (cause === 'timeout') await vi.advanceTimersByTimeAsync(101);
  else if (cause === 'close') await session.disconnect();
  else await finish(2);
  await finish(1);
  if (cause !== 'handler' && cause !== 'write') await finish(2);
  if (cause === 'write') await finish(3);
  expect(calls).toEqual(cause === 'write' ? [1, 2, 3] : [1, 2]);
  expect(ends).toMatchObject([{ kind: cause === 'close' ? 'disconnect' : 'error' }]);
  expect(peer.sent(0)).toEqual(cause === 'write' ? ['puback 1'] : cause === 'close' ? ['disconnect'] : []);
});

test('the write deadline starts at the head and a stuck PUBACK prevents a later PUBREC', async () => {
  const peer = exchangeBroker({ hold: ({ cmd }) => cmd === 'puback' });
  const { onMessage, finish } = handlers();
  const ends: SessionEnd[] = [];
  await createTransportClient(peer.transport, {
    clientId: 'p',
    delivery: parallel(2),
    timeoutMs: 20,
    onMessage,
    onSessionEnd(event) {
      ends.push(event);
    },
  }).connect();
  const wire = peer.connection(0);
  wire.deliver(publish(1));
  wire.deliver(publish(2, 2));
  await finish(2);
  await vi.advanceTimersByTimeAsync(100);
  expect(ends).toEqual([]);
  await finish(1);
  expect(peer.sent(0)).toEqual(['puback 1']);
  await vi.advanceTimersByTimeAsync(21);
  peer.releaseWrites();
  await settle();
  expect(ends).toMatchObject([{ kind: 'error', error: { code: 'ERR_MQTT_TIMEOUT' } }]);
  expect(peer.sent(0)).toEqual(['puback 1']);
});

test('overlapping subscription handlers share one slot until both finish', async () => {
  const peer = exchangeBroker({ connack: () => ({ subscriptionIdentifiersAvailable: false }) });
  const a = handlers();
  const b = handlers();
  const session = await createTransportClient(peer.transport, { clientId: 'p', delivery: parallel(2) }).connect();
  await session.subscribe('in', { qos: 2, onMessage: a.onMessage });
  await session.subscribe('#', { qos: 2, onMessage: b.onMessage });
  const wire = peer.connection(0);
  wire.deliver(publish(1, 2));
  wire.deliver(publish(2));
  wire.deliver(publish(3));
  await a.finish(1);
  await b.finish(2);
  expect(a.calls).toEqual([1, 2]);
  expect(b.calls).toEqual([1, 2]);
  await a.finish(2);
  expect(a.calls).toEqual([1, 2, 3]);
  expect(b.calls).toEqual([1, 2, 3]);
  expect(peer.sent(0)).toEqual(['subscribe', 'subscribe']);
  await a.finish(3);
  await b.finish(3);
  await b.finish(1);
  expect(peer.sent(0).slice(-3)).toEqual(['pubrec 1', 'puback 2', 'puback 3']);
  await session.disconnect();
});

test('the drain can still answer a resumed delivery without starting new handlers', async () => {
  const peer = exchangeBroker({ connack: (attempt) => ({ sessionPresent: attempt > 1 }) });
  const { onMessage, calls, finish } = handlers();
  const options = {
    clientId: 'p',
    sessionExpiryInterval: 60,
    sessionState: createSessionState(),
    delivery: parallel(2),
    onMessage,
  };
  await createTransportClient(peer.transport, options).connect();
  const first = peer.connection(0);
  first.deliver(publish(7, 2));
  first.end();
  await finish(7);
  const next = await createTransportClient(peer.transport, { ...options, cleanStart: false }).connect();
  const wire = peer.connection(1);
  const publishing = next.publish('out', 'x', { qos: 1 });
  await settle();
  const closing = next.disconnect();
  await settle();
  wire.deliver(publish(8, 2));
  wire.deliver(publish(7, 2, true));
  await settle();
  wire.deliver(release(7));
  await settle();
  wire.deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await Promise.all([closing, publishing]);
  expect(calls).toEqual([7]);
  expect(peer.sent(1).slice(1)).toEqual(['pubrec 7', 'pubcomp 7', 'disconnect']);
});

test.each(['waiting', 'failed QoS 1', 'failed QoS 2', 'failed earlier handler'])(
  'the drain skips a delivery that can no longer answer (%s) but waits for running handlers',
  async (kind) => {
    const peer = exchangeBroker({ connack: (attempt) => ({ sessionPresent: attempt > 1 }) });
    const { onMessage, calls, finish } = handlers();
    const options = {
      clientId: 'p',
      sessionExpiryInterval: 60,
      sessionState: createSessionState(),
      delivery: parallel(2),
      onMessage,
    };
    await createTransportClient(peer.transport, options).connect();
    const earlier = kind === 'failed earlier handler';
    const first = peer.connection(0);
    first.deliver(publish(7, 2));
    if (earlier) first.deliver(publish(8, 2));
    first.end();
    await finish(7);
    const next = await createTransportClient(peer.transport, { ...options, cleanStart: false }).connect();
    const wire = peer.connection(1);
    const publishing = next.publish('out', 'x', { qos: 1 });
    await settle();
    wire.deliver(publish(8, kind === 'failed QoS 1' ? 1 : 2, earlier));
    wire.deliver(publish(9, 2));
    if (kind === 'waiting') wire.deliver(publish(10, 2));
    const closing = next.disconnect();
    await settle();
    wire.deliver(publish(7, 2, true));
    await finish(9);
    expect(peer.sent(1)).toEqual(['publish out qos 1 id 1']);
    await finish(8, kind === 'waiting' ? undefined : new Error('failed'));
    expect(calls).toEqual([7, 8, 9]);
    expect(peer.sent(1).slice(1)).toEqual([...(kind === 'waiting' ? ['pubrec 8'] : []), 'pubrec 9', 'pubrec 7']);
    wire.deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
    await Promise.all([closing, publishing]);
    expect(vi.getTimerCount()).toBe(0);
  },
);
