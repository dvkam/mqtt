import { getEventListeners, once } from 'node:events';
import { readFileSync } from 'node:fs';
import { createServer, Socket } from 'node:net';
import tls from 'node:tls';
import { setImmediate } from 'node:timers/promises';
import { generate, parser, type Packet } from 'mqtt-packet';
import { expect, test, vi } from 'vitest';
import { createTcpClient, type TcpTlsOptions } from '../src/index.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';

const certificate = readFileSync(new URL('fixtures/tls/cert.pem', import.meta.url));
const privateKey = readFileSync(new URL('fixtures/tls/key.pem', import.meta.url));

test('TLS opening sends no MQTT CONNECT before authentication and preserves abort identity', async () => {
  const server = createServer();
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Expected TCP server address');
  const accepted = once(server, 'connection');
  const controller = new AbortController();
  const cause = new Error('Stop the pending TLS handshake');
  const connections = vi.spyOn(tls, 'connect');
  let restoreWrite = () => {};
  let peer: Socket | undefined;
  try {
    const options = { host: '127.0.0.1', port: address.port, clientId: 'tls-opening', signal: controller.signal, tls: {} };
    const factory = createTcpClient(options);
    const opening = factory.connect();
    const failure = opening.catch((reason: unknown) => reason);
    expect(factory.connect()).toBe(opening);
    expect(connections).toHaveBeenCalledTimes(1);
    const result = connections.mock.results[0];
    if (result?.type !== 'return') throw new Error('Expected native TLS socket');
    const writes = vi.spyOn(result.value, 'write');
    restoreWrite = () => {
      writes.mockRestore();
    };
    const connected = once(result.value, 'connect');
    const closed = new Promise<void>((resolve) => {
      result.value.once('close', () => {
        resolve();
      });
    });
    const acceptedArguments: readonly unknown[] = await accepted;
    const acceptedSocket = acceptedArguments[0];
    if (!(acceptedSocket instanceof Socket)) throw new Error('Expected accepted TCP socket');
    peer = acceptedSocket;
    peer.on('error', () => {});
    await connected;
    await setImmediate();
    expect(writes.mock.calls.some(([bytes]: readonly unknown[]) => Buffer.isBuffer(bytes) && bytes[0] === 0x10)).toBe(false);
    controller.abort(cause);
    expect(await failure).toBe(cause);
    await closed;
    expect(result.value.destroyed).toBe(true);
  } finally {
    controller.abort(cause);
    peer?.destroy();
    connections.mockRestore();
    restoreWrite();
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
  }
});

test('TLS handshake timeout closes the socket and removes cancellation ownership', async () => {
  const server = createServer();
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Expected TCP server address');
  const accepted = once(server, 'connection');
  const controller = new AbortController();
  let peer: Socket | undefined;
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout'] });
  try {
    const opening = createTcpClient({
      host: '127.0.0.1',
      port: address.port,
      clientId: 'tls-timeout',
      tls: {},
      signal: controller.signal,
      timeoutMs: 2000,
    })
      .connect()
      .catch((reason: unknown) => reason);
    const acceptedArguments: readonly unknown[] = await accepted;
    const acceptedSocket = acceptedArguments[0];
    if (!(acceptedSocket instanceof Socket)) throw new Error('Expected accepted TCP socket');
    peer = acceptedSocket;
    peer.on('error', () => {});
    vi.advanceTimersByTime(2000);
    expect(await opening).toMatchObject({ message: 'TLS connection timed out', code: 'ERR_MQTT_TIMEOUT', fatal: true });
    expect(getEventListeners(controller.signal, 'abort')).toHaveLength(0);
  } finally {
    controller.abort();
    vi.useRealTimers();
    peer?.destroy();
    await new Promise<void>((resolve) => {
      server.close(() => {
        resolve();
      });
    });
  }
});

test('a pre-aborted TLS attempt opens no native socket', async () => {
  const cause = new Error('TLS connection canceled before setup');
  const connections = vi.spyOn(tls, 'connect');
  try {
    await expect(
      createTcpClient({
        host: 'localhost',
        clientId: 'tls-pre-abort',
        tls: {},
        signal: AbortSignal.abort(cause),
      }).connect(),
    ).rejects.toBe(cause);
    expect(connections).not.toHaveBeenCalled();
  } finally {
    connections.mockRestore();
  }
});

test.each(['TCP', 'TLS'] as const)(
  '%s opening preserves a native failure when cancellation arrives during teardown',
  async (kind) => {
    const original = new Error('Native transport failure');
    const later = new Error('Later cancellation');
    const controller = new AbortController();
    const connections = kind === 'TLS' ? vi.spyOn(tls, 'connect') : vi.spyOn(Socket.prototype, 'connect');
    try {
      const opening = createTcpClient({
        host: '127.0.0.1',
        port: 1,
        clientId: 'tls-first-cause',
        tls: kind === 'TLS' ? {} : undefined,
        signal: controller.signal,
      })
        .connect()
        .catch((reason: unknown) => reason);
      const result = connections.mock.results[0];
      if (result?.type !== 'return') throw new Error('Expected native TLS socket');
      result.value.once('error', () => {
        controller.abort(later);
      });
      result.value.destroy(original);
      expect(await opening).toBe(original);
      expect(getEventListeners(controller.signal, 'abort')).toHaveLength(0);
    } finally {
      controller.abort(later);
      connections.mockRestore();
    }
  },
);

test('TLS setup forwards only supported fields and requires certificate verification', async () => {
  const socket = new tls.TLSSocket(new Socket());
  const connections = vi.spyOn(tls, 'connect').mockReturnValue(socket);
  const controller = new AbortController();
  const cause = new Error('End the configured TLS attempt');
  const ca = Buffer.from('fixture authority');
  const broaderSettings: tls.ConnectionOptions = {
    ca,
    ALPNProtocols: ['mqtt'],
    minVersion: 'TLSv1.2',
    maxVersion: 'TLSv1.3',
    rejectUnauthorized: false,
    checkServerIdentity: () => undefined,
    secureContext: tls.createSecureContext(),
    ALPNCallback: () => undefined,
  };
  try {
    const opening = createTcpClient({
      host: 'broker.example',
      clientId: 'strict-tls-settings',
      tls: broaderSettings,
      signal: controller.signal,
    })
      .connect()
      .catch((reason: unknown) => reason);
    expect(connections).toHaveBeenCalledExactlyOnceWith({
      host: 'broker.example',
      port: 8883,
      ca,
      cert: undefined,
      key: undefined,
      ALPNProtocols: ['mqtt'],
      minVersion: 'TLSv1.2',
      maxVersion: 'TLSv1.3',
      servername: 'broker.example',
      rejectUnauthorized: true,
    });
    controller.abort(cause);
    expect(await opening).toBe(cause);
  } finally {
    controller.abort(cause);
    connections.mockRestore();
    socket.destroy();
  }
});

async function tlsBroker(serverOptions: ReadonlyDeep<Pick<TcpTlsOptions, 'ALPNProtocols' | 'minVersion' | 'maxVersion'>>) {
  const sockets = new Set<tls.TLSSocket>();
  const protocols: (string | false | null)[] = [];
  const versions: (string | null)[] = [];
  let receivedBytes = 0;
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The handler writes its replies to `socket` and adds it to `sockets`, whose sockets the peer destroys when it closes. The rule accepts only a read-only type, and that would be false for this parameter.
  const server = tls.createServer({ cert: certificate, key: privateKey, ...serverOptions }, (socket) => {
    sockets.add(socket);
    protocols.push(socket.alpnProtocol);
    versions.push(socket.getProtocol());
    socket.on('error', () => {});
    socket.on('close', () => {
      sockets.delete(socket);
    });
    const codec = { protocolVersion: 5 };
    const decoder = parser(codec);
    socket.on('data', (chunk: string | Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
      receivedBytes += chunk.length;
      decoder.parse(typeof chunk === 'string' ? Buffer.from(chunk) : chunk);
    });
    decoder.on('packet', (packet: ReadonlyDeep<Packet>) => {
      if (packet.cmd === 'connect') socket.write(generate({ cmd: 'connack', reasonCode: 0, sessionPresent: false }, codec));
    });
  });
  server.on('tlsClientError', () => {});
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Expected TLS server address');
  return {
    port: address.port,
    protocols,
    versions,
    receivedBytes: () => receivedBytes,
    async close() {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>((resolve) => {
        server.close(() => {
          resolve();
        });
      });
    },
  };
}

async function connectTls(port: number, settings: ReadonlyDeep<Omit<TcpTlsOptions, 'ca' | 'cert' | 'key'>>, trusted = true) {
  const session = await createTcpClient({
    host: '127.0.0.1',
    port,
    clientId: 'tls-handshake',
    timeoutMs: 5000,
    tls: { ca: trusted ? certificate : undefined, servername: 'localhost', ...settings },
  }).connect();
  await session.disconnect();
}

test.each([
  ['without ALPN', {}],
  ['with ALPN', { ALPNProtocols: ['mqtt'] }],
] as const)('TLS client that offers no ALPN protocol connects to a broker %s', async (_label, serverOptions) => {
  const broker = await tlsBroker(serverOptions);
  try {
    await connectTls(broker.port, {});
    expect(broker.protocols).toEqual([false]);
  } finally {
    await broker.close();
  }
});

test.each([
  ['a protocol list', ['x-unused', 'mqtt']],
  ['wire format', Uint8Array.of(8, ...Buffer.from('x-unused'), 4, ...Buffer.from('mqtt'))],
] as const)(
  'TLS client connects when the broker selects an offered ALPN protocol from %s',
  async (_label, ALPNProtocols: ReadonlyDeep<TcpTlsOptions['ALPNProtocols']>) => {
    const broker = await tlsBroker({ ALPNProtocols: ['mqtt'] });
    try {
      await connectTls(broker.port, { ALPNProtocols });
      expect(broker.protocols).toEqual(['mqtt']);
      expect(broker.receivedBytes()).toBeGreaterThan(0);
    } finally {
      await broker.close();
    }
  },
);

test.each([
  ['a protocol list', ['mqtt']],
  ['wire format', Uint8Array.of(4, ...Buffer.from('mqtt'))],
] as const)(
  'TLS client fails before MQTT CONNECT when the broker negotiates none of the ALPN protocols from %s',
  async (_label, ALPNProtocols: ReadonlyDeep<TcpTlsOptions['ALPNProtocols']>) => {
    const broker = await tlsBroker({});
    const connections = vi.spyOn(tls, 'connect');
    const writes = vi.spyOn(tls.TLSSocket.prototype, 'write');
    try {
      await expect(connectTls(broker.port, { ALPNProtocols })).rejects.toMatchObject({
        message: 'TLS server did not negotiate an offered ALPN protocol',
        code: 'ERR_MQTT_TRANSPORT',
      });
      const result = connections.mock.results[0];
      if (result?.type !== 'return') throw new Error('Expected native TLS socket');
      expect(result.value.alpnProtocol).toBe(false);
      expect(result.value.destroyed).toBe(true);
      expect(writes).not.toHaveBeenCalled();
      expect(broker.receivedBytes()).toBe(0);
    } finally {
      writes.mockRestore();
      connections.mockRestore();
      await broker.close();
    }
  },
);

test.each(['TLSv1.2', 'TLSv1.3'] as const)('TLS minVersion and maxVersion pin the handshake to %s', async (version) => {
  const broker = await tlsBroker({ minVersion: 'TLSv1.2', maxVersion: 'TLSv1.3' });
  try {
    await connectTls(broker.port, { minVersion: version, maxVersion: version });
    expect(broker.versions).toEqual([version]);
  } finally {
    await broker.close();
  }
});

test('TLS maxVersion below the broker minimum fails the handshake before MQTT CONNECT', async () => {
  const broker = await tlsBroker({ minVersion: 'TLSv1.3' });
  try {
    await expect(connectTls(broker.port, { maxVersion: 'TLSv1.2' })).rejects.toBeInstanceOf(Error);
    expect(broker.protocols).toEqual([]);
    expect(broker.receivedBytes()).toBe(0);
  } finally {
    await broker.close();
  }
});

test.each([
  ['an untrusted certificate', false, {}, 'DEPTH_ZERO_SELF_SIGNED_CERT'],
  ['a mismatched host name', true, { servername: 'broker.example' }, 'ERR_TLS_CERT_ALTNAME_INVALID'],
] as const)('TLS verification rejects %s even when native fields try to disable it', async (_label, trusted, override, code) => {
  const broker = await tlsBroker({ ALPNProtocols: ['mqtt'] });
  const broaderSettings: tls.ConnectionOptions = {
    ALPNProtocols: ['mqtt'],
    minVersion: 'TLSv1.2',
    rejectUnauthorized: false,
    checkServerIdentity: () => undefined,
    ...override,
  };
  try {
    await expect(connectTls(broker.port, broaderSettings, trusted)).rejects.toMatchObject({ code });
    expect(broker.receivedBytes()).toBe(0);
  } finally {
    await broker.close();
  }
});
