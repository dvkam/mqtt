import { execFileSync } from 'node:child_process';
import { getEventListeners, once } from 'node:events';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { createServer, Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import tls from 'node:tls';
import { setImmediate } from 'node:timers/promises';
import { afterAll, beforeAll, expect, test, vi } from 'vitest';
import { createTcpClient } from '../src/index.js';
import type { ReadonlyBytes } from '../src/util/bytes.js';

const certificateDirectory = mkdtempSync(join(tmpdir(), 'mqtt-tcp-tls-'));
let brokerKey = Buffer.alloc(0);
let brokerCertificate = Buffer.alloc(0);

beforeAll(() => {
  execFileSync(
    'openssl',
    [
      'req',
      '-x509',
      '-newkey',
      'rsa:2048',
      '-nodes',
      '-days',
      '1',
      '-subj',
      '/CN=localhost',
      '-addext',
      'subjectAltName=DNS:localhost',
      '-keyout',
      join(certificateDirectory, 'broker.key'),
      '-out',
      join(certificateDirectory, 'broker.pem'),
    ],
    { stdio: 'ignore' },
  );
  brokerKey = readFileSync(join(certificateDirectory, 'broker.key'));
  brokerCertificate = readFileSync(join(certificateDirectory, 'broker.pem'));
});

afterAll(() => {
  rmSync(certificateDirectory, { recursive: true, force: true });
});

interface BrokerConnection {
  readonly alpnProtocol: string | false | null;
  readonly protocol: string | null;
  readonly received: readonly ReadonlyBytes[];
}

/** A TLS peer that answers the first MQTT CONNECT with a successful MQTT 5 CONNACK. */
async function startTlsBroker(settings: Readonly<{ protocols?: readonly string[]; maxVersion?: tls.SecureVersion }>) {
  const connections: BrokerConnection[] = [];
  const serverOptions: tls.TlsOptions = { key: brokerKey, cert: brokerCertificate, maxVersion: settings.maxVersion };
  if (settings.protocols !== undefined) serverOptions.ALPNProtocols = [...settings.protocols];
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The handler calls `write` and `end` on `socket`, which is how this scripted peer answers the client under test. The rule accepts only a read-only type, and that would be false for this parameter.
  const server = tls.createServer(serverOptions, (socket) => {
    const received: ReadonlyBytes[] = [];
    socket.on('error', () => {});
    socket.on('data', (chunk: Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
      if (received.length === 0 && chunk[0] === 0x10) socket.write(Buffer.from([0x20, 0x03, 0x00, 0x00, 0x00]));
      received.push(chunk);
    });
    socket.once('end', () => {
      socket.end();
    });
    connections.push({ alpnProtocol: socket.alpnProtocol, protocol: socket.getProtocol(), received });
  });
  const transportsClosed: Promise<void>[] = [];
  server.on('connection', (socket: Readonly<Pick<Socket, 'once'>>) => {
    transportsClosed.push(
      new Promise<void>((resolve) => {
        socket.once('close', () => {
          resolve();
        });
      }),
    );
  });
  server.listen(0);
  await once(server, 'listening');
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Expected TLS server address');
  return {
    port: address.port,
    connections,
    transportsClosed,
    async close() {
      await new Promise<void>((resolve) => {
        server.close(() => {
          resolve();
        });
      });
    },
  };
}

const offeredProtocols = {
  list: ['x-other', 'mqtt'],
  wire: new Uint8Array(Buffer.from('\x07x-other\x04mqtt', 'latin1')),
} as const;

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
      servername: 'broker.example',
      ALPNProtocols: undefined,
      minVersion: undefined,
      maxVersion: undefined,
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

test('TLS setup forwards ALPN and protocol versions and still discards verification overrides', async () => {
  const socket = new tls.TLSSocket(new Socket());
  const connections = vi.spyOn(tls, 'connect').mockReturnValue(socket);
  const controller = new AbortController();
  const cause = new Error('End the negotiated TLS attempt');
  const ALPNProtocols = ['mqtt'];
  const broaderSettings: tls.ConnectionOptions = {
    ALPNProtocols,
    minVersion: 'TLSv1.2',
    maxVersion: 'TLSv1.3',
    rejectUnauthorized: false,
    checkServerIdentity: () => undefined,
    secureContext: tls.createSecureContext(),
    secureProtocol: 'TLS_method',
  };
  try {
    const opening = createTcpClient({
      host: '127.0.0.1',
      clientId: 'negotiated-tls-settings',
      tls: broaderSettings,
      signal: controller.signal,
    })
      .connect()
      .catch((reason: unknown) => reason);
    expect(connections).toHaveBeenCalledExactlyOnceWith({
      host: '127.0.0.1',
      port: 8883,
      ca: undefined,
      cert: undefined,
      key: undefined,
      servername: undefined,
      ALPNProtocols,
      minVersion: 'TLSv1.2',
      maxVersion: 'TLSv1.3',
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

test.each(['list', 'wire'] as const)(
  'TLS connects with a %s ALPN offer when the broker selects an offered protocol',
  async (form) => {
    const broker = await startTlsBroker({ protocols: ['mqtt'] });
    try {
      const session = await createTcpClient({
        host: 'localhost',
        port: broker.port,
        clientId: 'tls-alpn',
        tls: { ca: brokerCertificate, ALPNProtocols: offeredProtocols[form] },
      }).connect();
      expect(broker.connections).toHaveLength(1);
      expect(broker.connections[0]?.alpnProtocol).toBe('mqtt');
      expect(broker.connections[0]?.received[0]?.[0]).toBe(0x10);
      await session.disconnect();
    } finally {
      await broker.close();
    }
  },
);

test.each(['list', 'wire'] as const)(
  'TLS with a %s ALPN offer fails before MQTT CONNECT when the broker negotiates none',
  async (form) => {
    const broker = await startTlsBroker({});
    const connections = vi.spyOn(tls, 'connect');
    try {
      const failure: unknown = await createTcpClient({
        host: 'localhost',
        port: broker.port,
        clientId: 'tls-alpn-missing',
        tls: { ca: brokerCertificate, ALPNProtocols: offeredProtocols[form] },
      })
        .connect()
        .catch((reason: unknown) => reason);
      expect(failure).toMatchObject({
        name: 'MqttError',
        code: 'ERR_MQTT_TRANSPORT',
        message: 'TLS handshake negotiated no offered ALPN protocol',
        fatal: true,
      });
      const result = connections.mock.results[0];
      if (result?.type !== 'return') throw new Error('Expected native TLS socket');
      expect(result.value.alpnProtocol).toBe(false);
      expect(result.value.destroyed).toBe(true);
      expect(broker.transportsClosed).toHaveLength(1);
      await Promise.all(broker.transportsClosed);
      expect(broker.connections.flatMap((connection) => connection.received)).toEqual([]);
    } finally {
      connections.mockRestore();
      await broker.close();
    }
  },
);

test.each([
  ['negotiates none', undefined],
  ['offers its own', ['mqtt']],
] as const)('TLS without ALPN connects to a broker that %s', async (_label, protocols) => {
  const broker = await startTlsBroker({ protocols });
  try {
    const session = await createTcpClient({
      host: 'localhost',
      port: broker.port,
      clientId: 'tls-no-alpn',
      tls: { ca: brokerCertificate },
    }).connect();
    expect(broker.connections[0]?.alpnProtocol).toBe(false);
    expect(broker.connections[0]?.received[0]?.[0]).toBe(0x10);
    await session.disconnect();
  } finally {
    await broker.close();
  }
});

test('TLS maxVersion selects the handshake protocol version', async () => {
  const broker = await startTlsBroker({});
  try {
    const session = await createTcpClient({
      host: 'localhost',
      port: broker.port,
      clientId: 'tls-max-version',
      tls: { ca: brokerCertificate, maxVersion: 'TLSv1.2' },
    }).connect();
    expect(broker.connections[0]?.protocol).toBe('TLSv1.2');
    await session.disconnect();
  } finally {
    await broker.close();
  }
});

test('TLS minVersion rejects a broker limited to an older protocol before MQTT CONNECT', async () => {
  const broker = await startTlsBroker({ maxVersion: 'TLSv1.2' });
  try {
    const failure: unknown = await createTcpClient({
      host: 'localhost',
      port: broker.port,
      clientId: 'tls-min-version',
      tls: { ca: brokerCertificate, minVersion: 'TLSv1.3' },
    })
      .connect()
      .catch((reason: unknown) => reason);
    expect(failure).toMatchObject({ code: 'ERR_SSL_TLSV1_ALERT_PROTOCOL_VERSION' });
    await Promise.all(broker.transportsClosed);
    expect(broker.connections).toEqual([]);
  } finally {
    await broker.close();
  }
});

test.each([
  ['an untrusted certificate', 'DEPTH_ZERO_SELF_SIGNED_CERT'],
  ['a wrong hostname', 'ERR_TLS_CERT_ALTNAME_INVALID'],
] as const)('TLS with ALPN still rejects %s despite native verification overrides', async (label, code) => {
  const broker = await startTlsBroker({ protocols: ['mqtt'] });
  const settings: tls.ConnectionOptions =
    label === 'a wrong hostname'
      ? { ALPNProtocols: ['mqtt'], ca: brokerCertificate, servername: 'wrong.example', checkServerIdentity: () => undefined }
      : { ALPNProtocols: ['mqtt'], rejectUnauthorized: false };
  try {
    const failure: unknown = await createTcpClient({
      host: 'localhost',
      port: broker.port,
      clientId: 'tls-verification',
      tls: settings,
    })
      .connect()
      .catch((reason: unknown) => reason);
    expect(failure).toMatchObject({ code });
    await Promise.all(broker.transportsClosed);
    expect(broker.connections.flatMap((connection) => connection.received)).toEqual([]);
  } finally {
    await broker.close();
  }
});
