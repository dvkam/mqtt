import { expect, test } from 'vitest';
import { createReconnectingClient, createTransportClient, type ByteClientOptions } from '../src/portableClient.js';
import { acknowledge, exchangeBroker, settle } from './experiments/exchange-broker.js';

test('admits 1,000 QoS 1 publishes in order as the peer gives back one of four places', async () => {
  const broker = exchangeBroker();
  const client = await createTransportClient(broker.transport, { clientId: 'slow', maxPendingPublishes: 4 }).connect();
  const peer = broker.connection(0);
  const completed: number[] = [];
  const order = Array.from({ length: 1_000 }, (_, i) => i);
  const pending = Promise.all(
    order.map(async (i) => {
      await client.publish(String(i), '', { qos: 1, wait: true });
      completed.push(i);
    }),
  );
  for (const i of order) {
    await settle();
    expect(peer.packets.length - 1 - i).toBe(Math.min(4, 1_000 - i));
    const packet = peer.packets[i + 1];
    if (packet?.cmd !== 'publish' || packet.qos !== 1) throw new Error('Expected a QoS 1 PUBLISH');
    expect(packet.topic).toBe(String(i));
    peer.deliver({ cmd: 'puback', messageId: packet.messageId, reasonCode: 0 });
  }
  await pending;
  expect(completed).toEqual(order);
  await client.disconnect();
});

test('bounds waiting calls and bytes separately and returns both on abort', async () => {
  const broker = exchangeBroker({ hold: (packet) => packet.cmd === 'publish' });
  const client = await createTransportClient(broker.transport, {
    clientId: 'bound',
    maxPendingPublishBytes: 12,
    maxWaitingPublishes: 2,
    maxWaitingPublishBytes: 13,
  }).connect();
  const first = client.publish('a', 'x');
  const controller = new AbortController();
  const large = client.publish('b', '123456', { wait: true, signal: controller.signal });
  await expect(client.publish('c', '', { wait: true })).rejects.toMatchObject({
    code: 'ERR_MQTT_CAPACITY',
    fatal: false,
    message: 'MQTT publication capacity exceeded: maxWaitingPublishBytes',
  });
  const cause = Symbol('cancel');
  controller.abort(cause);
  const next = client.publish('d', '', { wait: true });
  const last = client.publish('e', '', { wait: true });
  await expect(large).rejects.toBe(cause);
  await expect(client.publish('f', '', { wait: true })).rejects.toThrow('MQTT publication capacity exceeded: maxWaitingPublishes');
  await client.ping();
  expect(broker.sent(0)).toEqual(['publish a qos 0 id undefined', 'pingreq']);
  broker.releaseWrites();
  await first;
  await settle();
  expect(broker.sent(0)).toEqual([
    'publish a qos 0 id undefined',
    'pingreq',
    'publish d qos 0 id undefined',
    'publish e qos 0 id undefined',
  ]);
  broker.releaseWrites();
  await Promise.all([next, last]);
  await client.disconnect();
});

test('the waiter count rejects an excess call even with spare bytes', async () => {
  const broker = exchangeBroker();
  const client = await createTransportClient(broker.transport, {
    clientId: 'items',
    maxPendingPublishes: 1,
    maxWaitingPublishes: 1,
  }).connect();
  const first = client.publish('a', '', { qos: 1 });
  const queued = client.publish('b', '', { wait: true });
  await expect(client.publish('c', '', { wait: true })).rejects.toThrow('MQTT publication capacity exceeded: maxWaitingPublishes');
  broker.connection(0).deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await Promise.all([first, queued]);
  expect(broker.sent(0)).toEqual(['publish a qos 1 id 1', 'publish b qos 0 id undefined']);
  await client.disconnect();
});

test('a call without wait that would overtake a waiting call says so', async () => {
  const broker = exchangeBroker({ answer: acknowledge, hold: (packet) => packet.cmd === 'publish' });
  const client = await createTransportClient(broker.transport, { clientId: 'behind', maxPendingPublishBytes: 14 }).connect();
  const first = client.publish('a', '');
  const large = client.publish('b', '123456', { wait: true });
  await expect(client.publish('c', '')).rejects.toMatchObject({
    code: 'ERR_MQTT_CAPACITY',
    fatal: false,
    message: 'MQTT publication capacity exceeded: earlier publications wait. Pass wait: true to wait for a place',
  });
  broker.releaseWrites();
  await first;
  await settle();
  broker.releaseWrites();
  await large;
  await client.disconnect();
});

test('an aborted head lets the next waiter use spare bytes without a release', async () => {
  const broker = exchangeBroker({ answer: acknowledge, hold: (packet) => packet.topic === 'a' });
  const client = await createTransportClient(broker.transport, { clientId: 'fifo', maxPendingPublishBytes: 14 }).connect();
  const first = client.publish('a', '');
  const controller = new AbortController();
  const large = client.publish('b', '123', { wait: true, signal: controller.signal });
  const next = client.publish('c', '', { wait: true, qos: 2 });
  await settle();
  expect(broker.sent(0)).toEqual(['publish a qos 0 id undefined']);
  await expect(client.publish('d', '')).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
  controller.abort();
  await expect(large).rejects.toBe(controller.signal.reason);
  await next;
  expect(broker.sent(0)).toEqual(['publish a qos 0 id undefined', 'publish c qos 2 id 1', 'pubrel 1']);
  broker.releaseWrites();
  await first;
  await client.disconnect();
});

test('rejects a packet that cannot fit even without earlier work', async () => {
  const broker = exchangeBroker({ connack: () => ({ maximumPacketSize: 12 }) });
  const client = await createTransportClient(broker.transport, { clientId: 'size', maxPendingPublishBytes: 10 }).connect();
  const first = client.publish('a', '', { qos: 1 });
  await expect(client.publish('a', '€', { wait: true, qos: 1 })).rejects.toThrow(
    'MQTT publication capacity exceeded: larger than maxPendingPublishBytes',
  );
  await expect(client.publish('a', '€€€', { wait: true })).rejects.toThrow('Maximum Packet Size');
  broker.connection(0).deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await first;
  await client.disconnect();
});

test.each([true, false])('disconnect with drain %s rejects waiters before the active exchange settles', async (drain) => {
  const broker = exchangeBroker();
  const client = await createTransportClient(broker.transport, { clientId: 'closing', maxPendingPublishes: 1 }).connect();
  const active = client.publish('first', '', { qos: 1 }).catch((reason: unknown) => reason);
  const queued = [0, 1, 2].map(async (i) => client.publish(String(i), '', { wait: true }));
  const closed = client.disconnect({ drain });
  for (const pending of queued) await expect(pending).rejects.toMatchObject({ code: 'ERR_MQTT_CLOSING' });
  if (drain) broker.connection(0).deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await closed;
  await active;
  expect(broker.sent(0)).toEqual(['publish first qos 1 id 1', 'disconnect']);
});

test('a connection end rejects every waiter with its cause and carries none to a reconnect', async () => {
  const broker = exchangeBroker();
  const client = createReconnectingClient<ByteClientOptions>(createTransportClient.bind(undefined, broker.transport), {
    clientId: 'retry',
    maxPendingPublishes: 1,
  });
  const first = await client.session();
  const rejected: unknown[] = [];
  const pending = ['a', 'b', 'c'].map(async (topic) =>
    first.publish(topic, '', { qos: 1, wait: true }).catch((reason: unknown) => {
      rejected.push(reason);
    }),
  );
  broker.connection(0).end();
  await Promise.all(pending);
  expect(rejected).toHaveLength(3);
  expect(rejected[0]).toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  expect(rejected.every((error) => error === rejected[0])).toBe(true);
  await settle();
  expect(client.retryNow()).toBe(true);
  const second = await client.session();
  await second.publish('fresh', '', { wait: true });
  expect(broker.sent(1)).toEqual(['publish fresh qos 0 id undefined']);
  await client.disconnect();
});

test.each(['maxWaitingPublishes', 'maxWaitingPublishBytes'])('checks %s before opening a transport', async (key) => {
  const broker = exchangeBroker();
  await expect(createTransportClient(broker.transport, { clientId: 'bad', [key]: 0 }).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
  });
  expect(broker.connections).toHaveLength(0);
});

test('validates wait and observes an abort during property capture', async () => {
  const broker = exchangeBroker();
  const client = await createTransportClient(broker.transport, { clientId: 'options' }).connect();
  const invalid: Record<string, unknown> = { wait: 1 };
  await expect(client.publish('a', '', invalid)).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  const controller = new AbortController();
  await expect(
    client.publish('a', '', {
      wait: true,
      signal: controller.signal,
      get retain() {
        controller.abort();
        return false;
      },
    }),
  ).rejects.toBe(controller.signal.reason);
  expect(broker.sent(0)).toEqual([]);
  await client.disconnect();
});

test.each(['abort', 'end'])('keeps the first error when %s happens first', async (first) => {
  const broker = exchangeBroker();
  const client = await createTransportClient(broker.transport, { clientId: 'race', maxPendingPublishes: 1 }).connect();
  const active = client.publish('a', '', { qos: 1 }).catch((reason: unknown) => reason);
  const controller = new AbortController();
  const waiting = client.publish('b', '', { wait: true, signal: controller.signal }).catch((reason: unknown) => reason);
  if (first === 'abort') controller.abort();
  broker.connection(0).end();
  if (first === 'end') controller.abort();
  expect(await waiting).toBe(first === 'abort' ? controller.signal.reason : await active);
});

test('aborting the head, middle and tail returns their places and bytes and keeps the remaining order', async () => {
  const broker = exchangeBroker({ hold: ({ topic }) => topic === 'first' });
  const client = await createTransportClient(broker.transport, {
    clientId: 'unlink',
    maxPendingPublishes: 1,
    maxWaitingPublishes: 64,
    maxWaitingPublishBytes: 512,
  }).connect();
  const first = client.publish('first', '');
  // Each waiting publication takes eight bytes.
  const queue = Array.from({ length: 64 }, (_, i) => {
    const topic = String(i).padStart(2, '0');
    const controller = new AbortController();
    const pending = client.publish(topic, 'x', { wait: true, signal: controller.signal });
    return { topic, controller, pending };
  });
  const retained: string[] = [];
  const completed: Promise<void>[] = [first];
  for (const index of [0, 31, 63]) {
    const entry = queue[index];
    if (entry === undefined) throw new Error('Expected a waiting publish');
    entry.controller.abort();
    await expect(entry.pending).rejects.toBe(entry.controller.signal.reason);
  }
  for (const entry of queue) {
    if (entry.controller.signal.aborted) continue;
    retained.push(entry.topic);
    completed.push(entry.pending);
  }
  await expect(client.publish('a', 'x'.repeat(19), { wait: true })).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
  for (const topic of ['64', '65', '66']) {
    retained.push(topic);
    completed.push(client.publish(topic, 'x', { wait: true }));
  }
  await expect(client.publish('a', '', { wait: true })).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
  broker.releaseWrites();
  await Promise.all(completed);
  expect(broker.sent(0)).toEqual(['first', ...retained].map((topic) => 'publish ' + topic + ' qos 0 id undefined'));
  await client.disconnect();
});

test('the error for a full limit reads neither signal.aborted nor the transport', async () => {
  const reads: string[] = [];
  const broker = exchangeBroker({
    buffered: () => {
      reads.push('transport');
      return 0;
    },
  });
  const client = await createTransportClient(broker.transport, { clientId: 'full', maxPendingPublishes: 1 }).connect();
  const first = client.publish('a', '', { qos: 1 });
  const { signal } = new AbortController();
  Object.defineProperty(signal, 'aborted', {
    get() {
      reads.push('signal');
      throw new Error('broken signal');
    },
  });
  reads.length = 0;
  await expect(client.publish('b', '', { signal })).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY', fatal: false });
  expect(reads).toEqual([]);
  broker.connection(0).deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await first;
  await client.disconnect();
});
