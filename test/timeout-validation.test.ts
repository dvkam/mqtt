import { afterEach, expect, test, vi } from 'vitest';
import type { ReceivedPacket } from '../src/portable.js';
import { createTcpClient } from '../src/tcpClient.js';
import { connectPortable, type PacketTransport } from '../src/portable.js';
import { createWebSocketClient } from '../src/websocketClient.js';
import { createBrowserClient } from '../src/browserClient.js';
import { createSessionState, createTransportClient } from '../src/portableClient.js';
import { exchangeBroker } from './experiments/exchange-broker.js';
import { startCancellationPeer } from './experiments/node-cancellation-peer.js';
import type { ClientPacket } from '../src/wireCodec.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';

afterEach(() => {
  vi.unstubAllGlobals();
  vi.restoreAllMocks();
  vi.useRealTimers();
});

const invalidTimeouts = [0, -1, 0.5, 1.5, Number.NaN, Infinity, -Infinity, 2_147_483_648];

test('CONNECT keeps the Client Identifier validated before opening the transport', async () => {
  const options = { clientId: 'sensor-a', sessionState: createSessionState(), sessionExpiryInterval: 60 };
  const resuming = { ...options, cleanStart: false };
  const peer = exchangeBroker({
    connack: (connection) => ({ sessionPresent: connection === 2 }),
    opening() {
      resuming.clientId = 'sensor-b';
    },
  });
  const first = await createTransportClient(peer.transport, options).connect();
  await first.disconnect();

  resuming.clientId = 'sensor-a';
  const second = await createTransportClient(peer.transport, resuming).connect();
  expect(peer.connection(1).packets[0]).toMatchObject({ cmd: 'connect', clientId: 'sensor-a' });
  expect(second.connection.clientId).toBe('sensor-a');
  await second.disconnect();
});

test.each(['tcp', 'websocket'] as const)('%s retains its deadline across transport-to-session handoff', async (kind) => {
  const peer = await startCancellationPeer(kind);
  const limits = { clientId: 'stable-opening', timeoutMs: 3000, maxPendingPublishes: 1, maxPendingPublishBytes: 128 };
  const tcp = { host: peer.host, port: peer.port, ...limits };
  const websocket = { url: peer.url, ...limits };
  // The factory gets this very object, so the changes below reach it.
  const options = kind === 'tcp' ? tcp : websocket;
  try {
    const opening = (kind === 'tcp' ? createTcpClient(tcp) : createWebSocketClient(websocket)).connect();
    options.timeoutMs = Infinity;
    options.maxPendingPublishes = 0;
    options.maxPendingPublishBytes = 0;
    const client = await opening;
    await client.publish('a', 'hello');
    await client.disconnect();
    await peer.peerClosed;
    expect(peer.commands).toEqual(['connect', 'publish', 'disconnect']);
  } finally {
    await peer.close();
  }
});

test.each(invalidTimeouts)('rejects TCP timeout %s before endpoint access', async (timeoutMs) => {
  const endpoint = vi.fn<() => never>(() => {
    throw new Error('endpoint accessed');
  });
  const factory = createTcpClient({
    clientId: 'invalid-timeout',
    timeoutMs,
    get host(): string {
      return endpoint();
    },
  });
  expect(endpoint).not.toHaveBeenCalled();
  await expect(factory.connect()).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  expect(endpoint).not.toHaveBeenCalled();
});

test.each(invalidTimeouts)('rejects custom transport timeout %s before registration', async (timeoutMs) => {
  const listen = vi.fn<() => never>(() => {
    throw new Error('transport registered');
  });
  const send = vi.fn<() => Promise<void>>(async () => {});
  const close = vi.fn<() => Promise<void>>(async () => {});
  const transport: PacketTransport = { listen, send, close };
  await expect(connectPortable(transport, { clientId: 'invalid-timeout', timeoutMs })).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
  });
  expect(listen).not.toHaveBeenCalled();
  expect(send).not.toHaveBeenCalled();
  expect(close).not.toHaveBeenCalled();
});

test('pre-aborted TCP keeps its original reason ahead of invalid timeout', async () => {
  const reason = new Error('already aborted');
  const factory = createTcpClient({ clientId: 'aborted', host: 'unused', timeoutMs: Infinity, signal: AbortSignal.abort(reason) });
  await expect(factory.connect()).rejects.toBe(reason);
});

test.each(invalidTimeouts)('rejects native WebSocket timeout %s before construction', async (timeoutMs) => {
  const construct = vi.fn<() => never>(() => {
    throw new Error('socket constructed');
  });
  vi.stubGlobal('WebSocket', construct);
  await expect(createBrowserClient({ url: 'ws://unused', clientId: 'invalid', timeoutMs }).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
  });
  expect(construct).not.toHaveBeenCalled();
});

test.each(invalidTimeouts)('rejects Node WebSocket timeout %s before endpoint access', async (timeoutMs) => {
  const endpoint = vi.fn<() => never>(() => {
    throw new Error('endpoint accessed');
  });
  const factory = createWebSocketClient({
    clientId: 'invalid-timeout',
    timeoutMs,
    get url(): string {
      return endpoint();
    },
  });
  await expect(factory.connect()).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  expect(endpoint).not.toHaveBeenCalled();
});

test.each([1, 3000, 2_147_483_647])('uses validated timeout %s for the active session after caller mutation', async (timeoutMs) => {
  vi.useFakeTimers();
  let receive: (packet: ReadonlyDeep<ReceivedPacket>) => void;
  const transport: PacketTransport = {
    listen(onPacket) {
      receive = onPacket;
      return () => {};
    },
    async send(packet: ReadonlyDeep<ClientPacket>) {
      if (packet.cmd === 'connect') receive({ cmd: 'connack', reasonCode: 0, sessionPresent: false });
      return Promise.resolve();
    },
    async close() {},
  };
  const options = { clientId: 'stable-timeout', timeoutMs, maxPendingPublishes: 1, maxPendingPublishBytes: 128 };
  const client = await connectPortable(transport, options);
  options.timeoutMs = Infinity;
  options.maxPendingPublishes = 0;
  options.maxPendingPublishBytes = 0;
  const timer = vi.spyOn(globalThis, 'setTimeout');
  await client.publish('valid', 'message');
  expect(timer).toHaveBeenCalledWith(expect.any(Function), timeoutMs);
  await client.disconnect();
});

test.each(['connectTimeoutMs', 'handlerTimeoutMs'] as const)('rejects an invalid %s before the transport opens', async (option) => {
  const open = vi.fn<() => never>(() => {
    throw new Error('transport opened');
  });
  for (const value of invalidTimeouts)
    await expect(
      createTransportClient({ name: 'Unused', open }, { clientId: 'invalid-limit', [option]: value }).connect(),
    ).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  expect(open).not.toHaveBeenCalled();
});
