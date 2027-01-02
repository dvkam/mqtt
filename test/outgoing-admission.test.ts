import type { ReceivedPacket } from '../src/portable.js';
import { afterEach, beforeEach, expect, test, vi } from 'vitest';
beforeEach(() => {
  vi.useFakeTimers();
});
afterEach(() => {
  vi.clearAllTimers();
  vi.useRealTimers();
  vi.restoreAllMocks();
});
import { connectPortable, type PacketTransport } from '../src/portable.js';
import { PublicationAdmission } from '../src/publicationAdmission.js';
import type { ClientPacket } from '../src/wireCodec.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { createTransportClient } from '../src/portableClient.js';
import { entryAt } from './experiments/entry.js';
import { exchangeBroker } from './experiments/exchange-broker.js';

/** The scripted transport. Its `send` only reads the packet, so an override may forward the read-only view to it. */
type ReadingTransport = Omit<PacketTransport, 'send'> & { send: (packet: ReadonlyDeep<ClientPacket>) => Promise<void> };

function peer() {
  let receive: (packet: ReadonlyDeep<ReceivedPacket>) => void;
  const sent: string[] = [];
  const writes: { resolve: () => void; reject: (error: Readonly<Error>) => void }[] = [];
  const transport: ReadingTransport = {
    listen(onPacket) {
      receive = onPacket;
      return () => {};
    },
    async send(packet: ReadonlyDeep<ClientPacket>) {
      sent.push(packet.cmd);
      if (packet.cmd === 'publish')
        await new Promise<void>((resolve, reject) => {
          writes.push({ resolve, reject });
        });
      if (packet.cmd === 'connect') receive({ cmd: 'connack', reasonCode: 0, sessionPresent: false });
      if (packet.cmd === 'pingreq') receive({ cmd: 'pingresp' });
      if (packet.cmd === 'subscribe') receive({ cmd: 'suback', messageId: packet.messageId, granted: [0] });
    },
    async close() {},
  };
  return { transport, sent, writes };
}

test('rejects excess items before sending and preserves control capacity and reuse', async () => {
  const broker = peer();
  const options = { clientId: 'admission', maxPendingPublishes: 1, maxPendingPublishBytes: 100 };
  const client = await connectPortable(broker.transport, options);
  const first = client.publish('a', 'one').catch((reason: unknown) => reason);
  const excess = client.publish('a', 'two').catch((reason: unknown) => reason);
  expect(broker.writes).toHaveLength(1);
  await expect(excess).resolves.toMatchObject({
    message: 'MQTT publication exceeds maxPendingPublishes. Pass wait: true to wait for a place',
  });
  await client.ping();
  await client.subscribe('a');
  entryAt(broker.writes, 0).resolve();
  await first;
  const next = client.publish('a', 'one');
  entryAt(broker.writes, 1).resolve();
  await next;
  await client.disconnect();
  expect(broker.sent).toEqual(['connect', 'publish', 'pingreq', 'subscribe', 'publish', 'disconnect']);
});

test.each([
  ['a', '', 6],
  ['é', '😀', 11],
  ['a', 'x'.repeat(124), 131],
] as const)('counts exact MQTT wire bytes for topic %s', async (topic, payload, bytes) => {
  const broker = peer();
  const options = { clientId: 'bytes', maxPendingPublishes: 3, maxPendingPublishBytes: bytes };
  const client = await connectPortable(broker.transport, options);
  const first = client.publish(topic, payload).catch((reason: unknown) => reason);
  const excess = client.publish('a', '').catch((reason: unknown) => reason);
  expect(broker.writes).toHaveLength(1);
  await expect(excess).resolves.toMatchObject({
    message: 'MQTT publication exceeds maxPendingPublishBytes. Pass wait: true to wait for a place',
  });
  entryAt(broker.writes, 0).resolve();
  await first;
  await client.disconnect();
});

test('the error does not recommend waiting for a publication that the transport can never write', async () => {
  const peer = exchangeBroker({ hold: ({ cmd }) => cmd === 'publish' });
  const client = await createTransportClient(peer.transport, {
    clientId: 'budget',
    maxPendingPublishes: 1,
    maxBufferedBytes: 128,
  }).connect();
  const first = client.publish('a', '');
  const payload = 'x'.repeat(128);
  await expect(client.publish('a', payload)).rejects.toThrow(/^MQTT publication exceeds maxPendingPublishes$/u);
  await expect(client.publish('a', payload, { wait: true })).rejects.toThrow('Exchange broker write budget exceeded');
  await expect(client.publish('a', '')).rejects.toThrow('Pass wait: true');
  peer.releaseWrites();
  await first;
  await client.disconnect();
});

test('the error does not recommend waiting when the transport filled the queue while it was asked', async () => {
  let refill = (): void => {};
  const peer = exchangeBroker({
    hold: ({ cmd }) => cmd === 'publish',
    buffered: () => {
      refill();
      return 0;
    },
  });
  const client = await createTransportClient(peer.transport, {
    clientId: 'reentrant',
    maxPendingPublishes: 1,
    maxWaitingPublishes: 1,
  }).connect();
  const first = client.publish('a', '');
  let waiting: Promise<void> | undefined;
  refill = () => {
    refill = () => {};
    waiting = client.publish('a', '', { wait: true });
  };
  await expect(client.publish('a', '')).rejects.toThrow(/^MQTT publication exceeds maxPendingPublishes$/u);
  await client.disconnect({ drain: false });
  await expect(waiting).rejects.toThrow('closing');
  peer.releaseWrites();
  await Promise.allSettled([first]);
});

test.each(['abort', 'disconnect'] as const)('the error does not recommend waiting after an %s by the transport', async (kind) => {
  let interrupt = (): void => {};
  const peer = exchangeBroker({
    hold: ({ cmd }) => cmd === 'publish',
    buffered: () => {
      interrupt();
      return 0;
    },
  });
  const client = await createTransportClient(peer.transport, { clientId: 'ended', maxPendingPublishes: 1 }).connect();
  const first = client.publish('a', '');
  const controller = new AbortController();
  let closing: Promise<void> | undefined;
  interrupt = () => {
    interrupt = () => {};
    if (kind === 'abort') controller.abort();
    else closing = client.disconnect({ drain: false });
  };
  await expect(client.publish('a', '', { signal: controller.signal })).rejects.toThrow(
    /^MQTT publication exceeds maxPendingPublishes$/u,
  );
  peer.releaseWrites();
  await Promise.allSettled([first]);
  await (closing ?? client.disconnect());
});

test.each(['resolve', 'reject', 'throw'] as const)('releases reservations when send will %s', async (outcome) => {
  const broker = peer();
  const client = await connectPortable(broker.transport, {
    clientId: 'release',
    maxPendingPublishes: 1,
    maxPendingPublishBytes: 9,
  });
  const original = broker.transport.send.bind(broker.transport);
  const failure = new Error('send failed');
  if (outcome === 'throw')
    broker.transport.send = () => {
      throw failure;
    };
  const first = client.publish('a', 'one').catch((reason: unknown) => reason);
  if (outcome === 'resolve') entryAt(broker.writes, 0).resolve();
  if (outcome === 'reject') entryAt(broker.writes, 0).reject(failure);
  expect(await first).toBe(outcome === 'resolve' ? undefined : failure);
  broker.transport.send = original;
  const next = client.publish('a', 'one');
  entryAt(broker.writes, -1).resolve();
  await next;
  await client.disconnect();
});

test('default item limit rejects a burst before another send', async () => {
  const broker = peer();
  const client = await connectPortable(broker.transport, { clientId: 'default-items' });
  const pending = Array.from({ length: 32 }, async () => client.publish('a', ''));
  await expect(client.publish('a', '')).rejects.toThrow(
    'MQTT publication exceeds maxPendingPublishes. Pass wait: true to wait for a place',
  );
  expect(broker.writes).toHaveLength(32);
  for (const write of broker.writes) write.resolve();
  await Promise.all(pending);
  await client.disconnect();
});

test.each(['😀', 'é', 'a'.repeat(16_380)])('matches encoded wire size for payload %s', async (payload) => {
  const body = new TextEncoder().encode(payload).length + 4;
  let length = 1;
  for (let value = body; value >= 128; value = Math.floor(value / 128)) length++;
  const broker = peer();
  const client = await connectPortable(broker.transport, { clientId: 'utf8', maxPendingPublishBytes: 1 + length + body });
  const first = client.publish('a', payload);
  await expect(client.publish('a', '')).rejects.toThrow(
    'MQTT publication exceeds maxPendingPublishBytes. Pass wait: true to wait for a place',
  );
  entryAt(broker.writes, 0).resolve();
  await first;
  await client.disconnect();
});

test('reserves before reentrant transport work and snapshots configuration', async () => {
  const broker = peer();
  const options = { clientId: 'reentrant', maxPendingPublishes: 1 };
  const client = await connectPortable(broker.transport, options);
  options.maxPendingPublishes = 100;
  const original = broker.transport.send.bind(broker.transport);
  let nested: Promise<unknown> | undefined;
  broker.transport.send = async (packet: ReadonlyDeep<ClientPacket>) => {
    if (packet.cmd === 'publish') nested = client.publish('a', 'nested').catch((reason: unknown) => reason);
    await original(packet);
  };
  const pending = client.publish('a', 'first');
  await expect(nested).resolves.toMatchObject({
    message: 'MQTT publication exceeds maxPendingPublishes. Pass wait: true to wait for a place',
  });
  expect(broker.writes).toHaveLength(1);
  entryAt(broker.writes, 0).resolve();
  await pending;
  await client.disconnect();
});

test('timeout keeps the reservation until the actual send settles', async () => {
  const released = vi.spyOn(PublicationAdmission.prototype, 'release');
  const broker = peer();
  const client = await connectPortable(broker.transport, { clientId: 'timeout-reservation', timeoutMs: 100 });
  const pending = client.publish('a', 'held').catch((reason: unknown) => reason);
  vi.advanceTimersByTime(100);
  expect(await pending).toMatchObject({ message: 'MQTT operation timed out', code: 'ERR_MQTT_TIMEOUT', fatal: true });
  expect(released).not.toHaveBeenCalled();
  entryAt(broker.writes, 0).resolve();
  await vi.advanceTimersByTimeAsync(0);
  expect(released).toHaveBeenCalledTimes(1);
});

test('default byte limit rejects an oversized publication before transport send or timer', async () => {
  const broker = peer();
  const client = await connectPortable(broker.transport, { clientId: 'default-bytes' });
  const timer = vi.spyOn(globalThis, 'setTimeout');
  await expect(client.publish('a', 'x'.repeat(1024 * 1024))).rejects.toThrow(
    'MQTT publication alone exceeds maxPendingPublishBytes',
  );
  expect(broker.writes).toHaveLength(0);
  expect(timer).not.toHaveBeenCalled();
  await client.disconnect();
});
