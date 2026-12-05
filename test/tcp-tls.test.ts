import { execFileSync } from 'node:child_process';
import { getEventListeners, once } from 'node:events';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { createServer, Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import tls from 'node:tls';
import { setImmediate } from 'node:timers/promises';
import { generate, parser, type Packet } from 'mqtt-packet';
import { afterAll, beforeAll, expect, test, vi } from 'vitest';
import { createTcpClient, type TcpTlsOptions } from '../src/index.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';

const identity = { cert: Buffer.alloc(0), key: Buffer.alloc(0) };
let identityDirectory = '';

beforeAll(() => {
  identityDirectory = mkdtempSync(join(tmpdir(), 'mqtt-tls-'));
  const certificatePath = join(identityDirectory, 'cert.pem');
  const keyPath = join(identityDirectory, 'key.pem');
  execFileSync(
    'openssl',
    [
      'req',
      '-x509',
      '-newkey',
      'ec',
      '-pkeyopt',
      'ec_paramgen_curve:prime256v1',
      '-nodes',
      '-days',
      '1',
      '-subj',
      '/CN=localhost',
      '-addext',
      'subjectAltName=DNS:localhost',
      '-keyout',
      keyPath,
      '-out',
      certificatePath,
    ],
    { stdio: 'ignore' },
  );
  identity.cert = readFileSync(certificatePath);
  identity.key = readFileSync(keyPath);
});

afterAll(() => {
  if (identityDirectory !== '') rmSync(identityDirectory, { recursive: true, force: true });
});

/** A TLS broker that answers CONNECT with CONNACK and records what each accepted socket received and negotiated. */
async function tlsBroker(
  settings: Readonly<{ ALPNProtocols?: readonly string[]; minVersion?: tls.SecureVersion; maxVersion?: tls.SecureVersion }> = {},
) {
  const received: Buffer[] = [];
  const negotiated: { alpn: string | false | null; version: string | null }[] = [];
  const sockets = new Set<tls.TLSSocket>();
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The handler writes CONNACK to `socket` and adds it to `sockets`, which the fixture destroys when it closes. The rule accepts only a read-only type, and that would be false for this parameter.
  const server = tls.createServer({ ...identity, ...settings }, (socket) => {
    sockets.add(socket);
    socket.on('error', () => {});
    socket.on('close', () => {
      sockets.delete(socket);
    });
    negotiated.push({ alpn: socket.alpnProtocol, version: socket.getProtocol() });
    const codec = { protocolVersion: 5 };
    const decoder = parser(codec);
    socket.on('data', (chunk: string | Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
      const bytes = typeof chunk === 'string' ? Buffer.from(chunk) : chunk;
      received.push(Buffer.from(bytes));
      decoder.parse(bytes);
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
    received,
    negotiated,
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

function trusted(): TcpTlsOptions {
  return { ca: identity.cert, servername: 'localhost' };
}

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
    rejectUnauthorized: false,
    checkServerIdentity: () => undefined,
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
      ALPNProtocols: undefined,
      minVersion: undefined,
      maxVersion: undefined,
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

test('TLS setup forwards ALPN and protocol version bounds to the native handshake', async () => {
  const socket = new tls.TLSSocket(new Socket());
  const connections = vi.spyOn(tls, 'connect').mockReturnValue(socket);
  const controller = new AbortController();
  const cause = new Error('End the configured TLS attempt');
  try {
    const opening = createTcpClient({
      host: 'broker.example',
      clientId: 'tls-handshake-settings',
      tls: { ALPNProtocols: ['mqtt', 'x-mqtt'], minVersion: 'TLSv1.2', maxVersion: 'TLSv1.3' },
      signal: controller.signal,
    })
      .connect()
      .catch((reason: unknown) => reason);
    expect(connections).toHaveBeenCalledExactlyOnceWith({
      host: 'broker.example',
      port: 8883,
      ca: undefined,
      cert: undefined,
      key: undefined,
      ALPNProtocols: Buffer.from('\x04mqtt\x06x-mqtt', 'latin1'),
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

test('TLS offers a copy of wire-format ALPN bytes and accepts only an offered protocol', async () => {
  const socket = new tls.TLSSocket(new Socket());
  const connections = vi.spyOn(tls, 'connect').mockReturnValue(socket);
  const writes = vi.spyOn(socket, 'write');
  const wire = new Uint8Array([4, 0x6d, 0x71, 0x74, 0x74]);
  try {
    const opening = createTcpClient({
      host: 'broker.example',
      clientId: 'tls-wire-alpn',
      tls: { ALPNProtocols: wire },
    })
      .connect()
      .catch((reason: unknown) => reason);
    const calls: readonly (readonly unknown[])[] = connections.mock.calls;
    const settings = calls[0]?.[0];
    if (typeof settings !== 'object' || settings === null || !('ALPNProtocols' in settings)) {
      throw new Error('Expected native TLS settings');
    }
    const offered = settings.ALPNProtocols;
    expect(offered).toEqual(Buffer.from(wire));
    wire.fill(0x78, 1);
    expect(offered).toEqual(Buffer.from('\x04mqtt', 'latin1'));
    // A protocol the client did not offer fails the opening even when the native handshake reports it.
    socket.alpnProtocol = 'xxxx';
    socket.emit('secureConnect');
    expect(await opening).toMatchObject({
      message: 'TLS server did not negotiate an offered ALPN protocol',
      code: 'ERR_MQTT_TRANSPORT',
      fatal: true,
    });
    expect(socket.destroyed).toBe(true);
    expect(writes).not.toHaveBeenCalled();
  } finally {
    connections.mockRestore();
    socket.destroy();
  }
});

test.each([
  ['a string', () => 'mqtt'],
  ['an empty name', () => ['mqtt', '']],
  ['a name over 255 bytes', () => ['m'.repeat(256)]],
  ['a non-string name', () => ['mqtt', 5]],
  ['a truncated wire list', () => new Uint8Array([5, 0x6d, 0x71])],
  ['a zero-length wire entry', () => new Uint8Array([0])],
])('TLS rejects %s as ALPNProtocols before opening a socket', async (_name, protocols) => {
  const connections = vi.spyOn(tls, 'connect');
  try {
    const javascriptSettings: object = { ALPNProtocols: protocols() };
    await expect(
      createTcpClient({ host: 'broker.example', clientId: 'tls-invalid-alpn', tls: javascriptSettings }).connect(),
    ).rejects.toMatchObject({
      message: 'TLS ALPNProtocols must name protocols of 1 to 255 bytes each',
      code: 'ERR_MQTT_INVALID_ARGUMENT',
    });
    expect(connections).not.toHaveBeenCalled();
  } finally {
    connections.mockRestore();
  }
});

test('TLS negotiates an offered ALPN protocol and the requested version before MQTT CONNECT', async () => {
  const broker = await tlsBroker({ ALPNProtocols: ['mqtt'] });
  try {
    const client = await createTcpClient({
      host: '127.0.0.1',
      port: broker.port,
      clientId: 'tls-alpn',
      tls: { ...trusted(), ALPNProtocols: ['x-other', 'mqtt'], minVersion: 'TLSv1.2', maxVersion: 'TLSv1.2' },
    }).connect();
    expect(broker.negotiated).toEqual([{ alpn: 'mqtt', version: 'TLSv1.2' }]);
    await client.disconnect();
  } finally {
    await broker.close();
  }
});

test('TLS fails before MQTT CONNECT when a server negotiates no ALPN for a client that requested ALPN', async () => {
  const broker = await tlsBroker();
  try {
    await expect(
      createTcpClient({
        host: '127.0.0.1',
        port: broker.port,
        clientId: 'tls-alpn-missing',
        tls: { ...trusted(), ALPNProtocols: ['mqtt'] },
      }).connect(),
    ).rejects.toMatchObject({ message: 'TLS server did not negotiate an offered ALPN protocol', code: 'ERR_MQTT_TRANSPORT' });
    await setImmediate();
    expect(Buffer.concat(broker.received)).toHaveLength(0);
  } finally {
    await broker.close();
  }
});

test('TLS keeps the native handshake failure when a server shares no offered ALPN protocol', async () => {
  const broker = await tlsBroker({ ALPNProtocols: ['x-other'] });
  try {
    await expect(
      createTcpClient({
        host: '127.0.0.1',
        port: broker.port,
        clientId: 'tls-alpn-disjoint',
        tls: { ...trusted(), ALPNProtocols: ['mqtt'] },
      }).connect(),
    ).rejects.toMatchObject({ code: 'ERR_SSL_TLSV1_ALERT_NO_APPLICATION_PROTOCOL' });
    expect(Buffer.concat(broker.received)).toHaveLength(0);
  } finally {
    await broker.close();
  }
});

test.each([
  ['undefined', undefined],
  ['an empty list', []],
] as const)('TLS with %s ALPNProtocols connects to a server that negotiates no ALPN', async (_name, protocols) => {
  const broker = await tlsBroker();
  try {
    const client = await createTcpClient({
      host: '127.0.0.1',
      port: broker.port,
      clientId: 'tls-no-alpn',
      tls: { ...trusted(), ALPNProtocols: protocols },
    }).connect();
    expect(broker.negotiated).toEqual([{ alpn: false, version: 'TLSv1.3' }]);
    await client.disconnect();
  } finally {
    await broker.close();
  }
});

test('TLS version bounds that the server cannot meet fail the handshake before MQTT CONNECT', async () => {
  const broker = await tlsBroker({ maxVersion: 'TLSv1.2' });
  try {
    await expect(
      createTcpClient({
        host: '127.0.0.1',
        port: broker.port,
        clientId: 'tls-version-floor',
        tls: { ...trusted(), minVersion: 'TLSv1.3' },
      }).connect(),
    ).rejects.toMatchObject({ code: 'ERR_SSL_TLSV1_ALERT_PROTOCOL_VERSION' });
    expect(Buffer.concat(broker.received)).toHaveLength(0);
  } finally {
    await broker.close();
  }
});

test.each([
  ['an untrusted certificate', () => ({ servername: 'localhost' }), 'DEPTH_ZERO_SELF_SIGNED_CERT'],
  ['a mismatched hostname', () => ({ ca: identity.cert, servername: 'broker.example' }), 'ERR_TLS_CERT_ALTNAME_INVALID'],
])('TLS rejects %s even when JavaScript supplies native verification overrides', async (_name, verified, code) => {
  const broker = await tlsBroker({ ALPNProtocols: ['mqtt'] });
  try {
    const javascriptSettings: object = {
      ...verified(),
      ALPNProtocols: ['mqtt'],
      rejectUnauthorized: false,
      checkServerIdentity: () => undefined,
      secureContext: tls.createSecureContext({ ca: identity.cert }),
    };
    await expect(
      createTcpClient({ host: '127.0.0.1', port: broker.port, clientId: 'tls-strict', tls: javascriptSettings }).connect(),
    ).rejects.toMatchObject({ code });
    expect(Buffer.concat(broker.received)).toHaveLength(0);
  } finally {
    await broker.close();
  }
});
