import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import type { ByteInbound, ByteTransport, ByteWriter, OpenContext } from '../src/byteTransport.js';
import { createTransportClient } from '../src/portableClient.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { exchangeBroker, settle, type Delivery } from './experiments/exchange-broker.js';

beforeEach(() => {
  vi.useFakeTimers();
});
afterEach(() => {
  vi.useRealTimers();
});

const connack = Uint8Array.of(0x20, 3, 0, 0, 0);

/** Open after `openMs`, answer CONNECT after `answerMs`, and reject the open when the core gives up. */
function slowTransport(openMs: number, answerMs: number) {
  const closes: boolean[] = [];
  const aborts: unknown[] = [];
  const transport: ByteTransport = {
    name: 'Slow',
    async open(inbound: Readonly<ByteInbound>, { signal }: ReadonlyDeep<OpenContext>): Promise<ByteWriter> {
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(resolve, openMs);
        signal.addEventListener('abort', () => {
          clearTimeout(timer);
          aborts.push(signal.reason);
          reject(new Error('gave up'));
        });
      });
      return {
        bufferedBytes: 0,
        async write(chunk: ReadonlyDeep<Uint8Array>) {
          if (chunk[0] === 0x10) setTimeout(inbound.bytes, answerMs, connack);
          return Promise.resolve();
        },
        async close(force) {
          closes.push(force);
          return Promise.resolve();
        },
      };
    },
  };
  return { transport, closes, aborts };
}

async function attempt(
  openMs: number,
  answerMs: number,
  options: Readonly<{ connectTimeoutMs?: number; keepAlive?: number }> = {},
) {
  const peer = slowTransport(openMs, answerMs);
  const outcomes: unknown[] = [];
  const connect = async () => {
    try {
      const session = await createTransportClient(peer.transport, { clientId: 'slow', keepAlive: 0, ...options }).connect();
      outcomes.push('connected');
      return session;
    } catch (reason) {
      outcomes.push(reason);
      return undefined;
    }
  };
  const connecting = connect();
  await settle();
  return { ...peer, outcomes, connecting };
}

test('an attempt gets 30 seconds by default, longer than an operation', async () => {
  const { outcomes, connecting } = await attempt(14_000, 15_000);
  await vi.advanceTimersByTimeAsync(28_999);
  expect(outcomes).toEqual([]);
  await vi.advanceTimersByTimeAsync(1);
  expect(outcomes).toEqual(['connected']);
  const session = await connecting;
  await session?.disconnect();
});

test('one limit covers the open and the wait for CONNACK', async () => {
  const { outcomes, closes } = await attempt(600, 500, { connectTimeoutMs: 1000 });
  await vi.advanceTimersByTimeAsync(999);
  expect(outcomes).toEqual([]);
  await vi.advanceTimersByTimeAsync(1);
  expect(outcomes).toMatchObject([{ code: 'ERR_MQTT_TIMEOUT', fatal: true }]);
  expect(closes).toEqual([true]);
});

test('the signal of the open aborts at the limit with the error that connect() rejects with', async () => {
  const { outcomes, aborts } = await attempt(5000, 0, { connectTimeoutMs: 1000 });
  await vi.advanceTimersByTimeAsync(1000);
  expect(aborts).toMatchObject([{ code: 'ERR_MQTT_TIMEOUT', message: 'Slow connection timed out' }]);
  expect(outcomes).toEqual(aborts);
  expect(vi.getTimerCount()).toBe(0);
});

test('MQTT-3.1.2-20: a Keep Alive below the connect timeout ends the wait for CONNACK, also when it is above timeoutMs', async () => {
  const { outcomes } = await attempt(1, 60_000, { keepAlive: 10 });
  await vi.advanceTimersByTimeAsync(10_000);
  expect(outcomes).toEqual([]);
  await vi.advanceTimersByTimeAsync(1);
  expect(outcomes).toMatchObject([{ code: 'ERR_MQTT_TIMEOUT', message: 'MQTT Keep Alive passed before the CONNECT finished' }]);
});

test('operations keep the shorter limit once the session is open', async () => {
  const { outcomes, connecting } = await attempt(1, 1);
  await vi.advanceTimersByTimeAsync(2);
  expect(outcomes).toEqual(['connected']);
  const session = await connecting;
  const ping = session?.ping().catch((reason: unknown) => reason);
  await vi.advanceTimersByTimeAsync(3000);
  await expect(ping).resolves.toMatchObject({ code: 'ERR_MQTT_TIMEOUT' });
});

const publication = (qos: 1 | 2, messageId: number): Delivery => ({
  cmd: 'publish',
  topic: 'a',
  payload: 'hi',
  qos,
  messageId,
});

test.each([1, 2] as const)('a QoS %i handler has no limit by default, and its acknowledgment follows it', async (qos) => {
  const peer = exchangeBroker();
  const { promise, resolve } = Promise.withResolvers<void>();
  const session = await createTransportClient(peer.transport, {
    clientId: 'patient',
    keepAlive: 0,
    onMessage: async () => promise,
  }).connect();
  const connection = peer.connection(0);
  connection.deliver(publication(qos, 7));
  await vi.advanceTimersByTimeAsync(3_600_000);
  expect(connection.frames).toEqual([]);
  resolve();
  await settle();
  expect(connection.frames).toEqual([[qos === 1 ? 0x40 : 0x50, 2, 0, 7]]);
  await session.disconnect();
});

test.each([1, 2] as const)('handlerTimeoutMs ends the session of a QoS %i handler that takes longer', async (qos) => {
  const peer = exchangeBroker();
  const ends: unknown[] = [];
  await createTransportClient(peer.transport, {
    clientId: 'impatient',
    keepAlive: 0,
    handlerTimeoutMs: 5000,
    onMessage: async () => new Promise<void>(() => {}),
    onSessionEnd(end) {
      ends.push(end);
    },
  }).connect();
  peer.connection(0).deliver(publication(qos, 7));
  await vi.advanceTimersByTimeAsync(4999);
  expect(ends).toEqual([]);
  await vi.advanceTimersByTimeAsync(1);
  expect(ends).toMatchObject([{ kind: 'error', error: { code: 'ERR_MQTT_TIMEOUT', message: 'MQTT message handler timed out' } }]);
  expect(peer.connection(0).frames).toEqual([]);
});

test('a handler that ends its own session and then fails leaves no unobserved rejection', async () => {
  const peer = exchangeBroker();
  const caller = new AbortController();
  const ends: unknown[] = [];
  await createTransportClient(peer.transport, {
    clientId: 'self-ending',
    signal: caller.signal,
    handlerTimeoutMs: 5000,
    async onMessage() {
      peer.connection(0).end();
      await Promise.resolve();
      throw new Error('late failure');
    },
    onSessionEnd(end) {
      ends.push(end);
    },
  }).connect();
  peer.connection(0).deliver(publication(1, 7));
  await settle();
  expect(ends).toMatchObject([{ kind: 'error', error: { code: 'ERR_MQTT_TRANSPORT' } }]);
});

test('a session that ends while a handler runs leaves no timer of the handler limit behind', async () => {
  const peer = exchangeBroker();
  await createTransportClient(peer.transport, {
    clientId: 'interrupted',
    keepAlive: 0,
    handlerTimeoutMs: 600_000,
    onMessage: async () => new Promise<void>(() => {}),
  }).connect();
  await vi.advanceTimersByTimeAsync(5000);
  peer.connection(0).deliver(publication(1, 7));
  await settle();
  expect(vi.getTimerCount()).toBe(1);
  peer.connection(0).end();
  await settle();
  expect(vi.getTimerCount()).toBe(0);
});

test('an operation that starts before the CONNECT write settled keeps the shorter limit', async () => {
  const writes: (number | undefined)[] = [];
  const outcomes: unknown[] = [];
  const transport: ByteTransport = {
    name: 'Held',
    async open(inbound: Readonly<ByteInbound>): Promise<ByteWriter> {
      return Promise.resolve({
        bufferedBytes: 0,
        async write(chunk: ReadonlyDeep<Uint8Array>) {
          writes.push(chunk[0]);
          // CONNACK and a PUBREL arrive in one chunk while the CONNECT write is pending. The client answers with PUBCOMP.
          if (chunk[0] === 0x10) inbound.bytes(Uint8Array.of(...connack, 0x62, 2, 0, 7));
          return new Promise<void>(() => {});
        },
        async close() {},
      });
    },
  };
  createTransportClient(transport, { clientId: 'held', keepAlive: 0, connectTimeoutMs: 1000, timeoutMs: 50 })
    .connect()
    .catch((reason: unknown) => {
      outcomes.push(reason);
    });
  await settle();
  expect(writes).toEqual([0x10, 0x70]);
  await vi.advanceTimersByTimeAsync(49);
  expect(outcomes).toEqual([]);
  await vi.advanceTimersByTimeAsync(1);
  expect(outcomes).toMatchObject([{ code: 'ERR_MQTT_TIMEOUT', message: 'MQTT operation timed out' }]);
});
