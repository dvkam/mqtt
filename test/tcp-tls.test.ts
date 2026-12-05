import { execFileSync } from 'node:child_process';
import { getEventListeners, once } from 'node:events';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { createServer, Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import tls from 'node:tls';
import { setImmediate } from 'node:timers/promises';
import { generate, parser, type Packet } from 'mqtt-packet';
import { afterAll, beforeAll, expect, test, vi } from 'vitest';
import { createTcpClient, type TcpTlsOptions } from '../src/index.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';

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
  const broaderSettingsWithoutNewFields: tls.ConnectionOptions = broaderSettings;
  try {
    const opening = createTcpClient({
      host: 'broker.example',
      clientId: 'strict-tls-settings',
      tls: broaderSettingsWithoutNewFields,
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
      rejectUnauthorized: true,
    });
    const forwarded: unknown = connections.mock.calls[0]?.[0];
    if (typeof forwarded !== 'object' || forwarded === null) throw new Error('Expected native TLS options');
    expect(Object.keys(forwarded)).not.toEqual(expect.arrayContaining(['ALPNProtocols']));
    expect(Object.keys(forwarded)).not.toEqual(expect.arrayContaining(['minVersion']));
    expect(Object.keys(forwarded)).not.toEqual(expect.arrayContaining(['maxVersion']));
    controller.abort(cause);
    expect(await opening).toBe(cause);
  } finally {
    controller.abort(cause);
    connections.mockRestore();
    socket.destroy();
  }
});

test('TLS setup forwards ALPN and the version range and still requires certificate verification', async () => {
  const socket = new tls.TLSSocket(new Socket());
  const connections = vi.spyOn(tls, 'connect').mockReturnValue(socket);
  const controller = new AbortController();
  const cause = new Error('End the configured TLS attempt');
  const ALPNProtocols = ['mqtt'];
  const broaderSettings: tls.ConnectionOptions = {
    ALPNProtocols,
    minVersion: 'TLSv1.2',
    maxVersion: 'TLSv1.3',
    rejectUnauthorized: false,
    checkServerIdentity: () => undefined,
    secureContext: tls.createSecureContext(),
    ALPNCallback: () => 'mqtt',
  };
  try {
    const opening = createTcpClient({
      host: 'broker.example',
      clientId: 'strict-tls-alpn-settings',
      tls: broaderSettings,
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
      servername: 'broker.example',
      rejectUnauthorized: true,
      ALPNProtocols,
      minVersion: 'TLSv1.2',
      maxVersion: 'TLSv1.3',
    });
    controller.abort(cause);
    expect(await opening).toBe(cause);
  } finally {
    controller.abort(cause);
    connections.mockRestore();
    socket.destroy();
  }
});

test.each([
  ['a protocol the client did not offer', 'h2'],
  ['a prefix of an offered protocol', 'mq'],
  ['no protocol', false],
] as const)('TLS fails before MQTT CONNECT when the server selects %s', async (_case, selected) => {
  const socket = new tls.TLSSocket(new Socket());
  const connections = vi.spyOn(tls, 'connect').mockReturnValue(socket);
  const writes = vi.spyOn(socket, 'write');
  try {
    const opening = createTcpClient({
      host: 'broker.example',
      clientId: 'alpn-mismatch',
      tls: { ALPNProtocols: Buffer.from('\x04mqtt\x08x-mqtt/5') },
    })
      .connect()
      .catch((reason: unknown) => reason);
    socket.alpnProtocol = selected;
    socket.emit('secureConnect');
    expect(await opening).toMatchObject({
      code: 'ERR_MQTT_TRANSPORT',
      message: 'TLS server negotiated no offered ALPN protocol',
    });
    expect(socket.destroyed).toBe(true);
    expect(writes).not.toHaveBeenCalled();
  } finally {
    connections.mockRestore();
    writes.mockRestore();
    socket.destroy();
  }
});

const fixtureDirectory = mkdtempSync(join(tmpdir(), 'mqtt-tcp-tls-'));
let authority = Buffer.alloc(0);
let serverCertificate = Buffer.alloc(0);
let serverKey = Buffer.alloc(0);

beforeAll(() => {
  const file = (name: string) => join(fixtureDirectory, name);
  const openssl = (...parameters: readonly string[]) => {
    execFileSync('openssl', parameters, { stdio: 'ignore' });
  };
  openssl(
    'req',
    '-x509',
    '-newkey',
    'rsa:2048',
    '-nodes',
    '-days',
    '1',
    '-subj',
    '/CN=MQTT TLS test CA',
    '-keyout',
    file('ca.key'),
    '-out',
    file('ca.pem'),
  );
  openssl(
    'req',
    '-new',
    '-newkey',
    'rsa:2048',
    '-nodes',
    '-subj',
    '/CN=localhost',
    '-keyout',
    file('server.key'),
    '-out',
    file('server.csr'),
  );
  writeFileSync(file('server.ext'), 'subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n');
  openssl(
    'x509',
    '-req',
    '-in',
    file('server.csr'),
    '-CA',
    file('ca.pem'),
    '-CAkey',
    file('ca.key'),
    '-CAcreateserial',
    '-days',
    '1',
    '-extfile',
    file('server.ext'),
    '-out',
    file('server.pem'),
  );
  authority = readFileSync(file('ca.pem'));
  serverCertificate = readFileSync(file('server.pem'));
  serverKey = readFileSync(file('server.key'));
});

afterAll(() => {
  rmSync(fixtureDirectory, { recursive: true, force: true });
});

interface PeerSession {
  readonly alpnProtocol: string | false | null;
  readonly protocol: string | null;
  readonly bytes: () => number;
}

/** A TLS peer that answers CONNECT with CONNACK and records what each authenticated connection negotiated. */
async function tlsBroker(settings: { readonly ALPNProtocols?: readonly string[]; readonly maxVersion?: tls.SecureVersion }) {
  const sessions: PeerSession[] = [];
  const sockets = new Set<tls.TLSSocket>();
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The handler writes CONNACK to `socket` and adds it to `sockets`, whose sockets the peer destroys when it closes. The rule accepts only a read-only type, and that would be false for this parameter.
  const server = tls.createServer({ key: serverKey, cert: serverCertificate, ...settings }, (socket) => {
    sockets.add(socket);
    socket.on('error', () => {});
    let received = 0;
    sessions.push({ alpnProtocol: socket.alpnProtocol, protocol: socket.getProtocol(), bytes: () => received });
    const codec = { protocolVersion: 5 };
    const decoder = parser(codec);
    socket.on('data', (chunk: string | Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
      received += chunk.length;
      decoder.parse(typeof chunk === 'string' ? Buffer.from(chunk) : chunk);
    });
    decoder.on('packet', (packet: ReadonlyDeep<Packet>) => {
      if (packet.cmd === 'connect') socket.write(generate({ cmd: 'connack', reasonCode: 0, sessionPresent: false }, codec));
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Expected a TLS server address');
  return {
    sessions,
    /** The bytes that every recorded connection received after the handshake. */
    receivedBytes: () => sessions.reduce((total, session) => total + session.bytes(), 0),
    connection: (clientId: string) => ({ host: '127.0.0.1', port: address.port, clientId }),
    trust: (): TcpTlsOptions => ({ ca: authority, servername: 'localhost' }),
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

test('TLS completes MQTT after the server selects an offered ALPN protocol within the version range', async () => {
  const peer = await tlsBroker({ ALPNProtocols: ['mqtt'] });
  try {
    const session = await createTcpClient({
      ...peer.connection('alpn-agreed'),
      tls: { ...peer.trust(), ALPNProtocols: ['x-other', 'mqtt'], minVersion: 'TLSv1.2', maxVersion: 'TLSv1.2' },
    }).connect();
    await session.disconnect();
    expect(peer.sessions).toMatchObject([{ alpnProtocol: 'mqtt', protocol: 'TLSv1.2' }]);
    expect(peer.receivedBytes()).toBeGreaterThan(0);
  } finally {
    await peer.close();
  }
});

test.each([
  ['omits ALPN', undefined],
  ['offers an empty ALPN list', []],
] as const)('a client that %s completes MQTT with a server that negotiates no ALPN', async (_case, ALPNProtocols) => {
  const peer = await tlsBroker({});
  try {
    const tlsOptions: TcpTlsOptions = ALPNProtocols === undefined ? peer.trust() : { ...peer.trust(), ALPNProtocols };
    const session = await createTcpClient({ ...peer.connection('alpn-absent'), tls: tlsOptions }).connect();
    await session.disconnect();
    expect(peer.sessions).toMatchObject([{ alpnProtocol: false, protocol: 'TLSv1.3' }]);
  } finally {
    await peer.close();
  }
});

test.each([
  ['a list of names', (): TcpTlsOptions['ALPNProtocols'] => ['mqtt']],
  ['wire-format bytes', (): TcpTlsOptions['ALPNProtocols'] => Uint8Array.of(4, 0x6d, 0x71, 0x74, 0x74)],
] as const)('TLS with ALPN as %s fails before MQTT CONNECT when the server negotiates no protocol', async (_case, offer) => {
  const peer = await tlsBroker({});
  try {
    await expect(
      createTcpClient({ ...peer.connection('alpn-ignored'), tls: { ...peer.trust(), ALPNProtocols: offer() } }).connect(),
    ).rejects.toMatchObject({
      code: 'ERR_MQTT_TRANSPORT',
      message: 'TLS server negotiated no offered ALPN protocol',
    });
    await setImmediate();
    // Under TLS 1.3 the client can close before the server reports the connection, so the list may be empty.
    expect(peer.sessions.filter(({ alpnProtocol }) => alpnProtocol !== false)).toHaveLength(0);
    expect(peer.receivedBytes()).toBe(0);
  } finally {
    await peer.close();
  }
});

test('TLS minVersion above the server maximum fails the handshake before MQTT CONNECT', async () => {
  const peer = await tlsBroker({ maxVersion: 'TLSv1.2' });
  try {
    const failure: unknown = await createTcpClient({
      ...peer.connection('tls-version'),
      tls: { ...peer.trust(), minVersion: 'TLSv1.3' },
    })
      .connect()
      .catch((reason: unknown) => reason);
    if (!(failure instanceof Error) || !('code' in failure) || typeof failure.code !== 'string') {
      throw new Error('Expected a native TLS error');
    }
    expect(failure.code).toMatch(/^ERR_SSL_/u);
    expect(peer.sessions).toHaveLength(0);
  } finally {
    await peer.close();
  }
});

test('TLS maxVersion caps the negotiated protocol version', async () => {
  const peer = await tlsBroker({});
  try {
    const session = await createTcpClient({
      ...peer.connection('tls-maximum'),
      tls: { ...peer.trust(), maxVersion: 'TLSv1.2' },
    }).connect();
    await session.disconnect();
    expect(peer.sessions).toMatchObject([{ protocol: 'TLSv1.2' }]);
  } finally {
    await peer.close();
  }
});

test.each([
  ['an unknown authority', { ca: undefined }, 'UNABLE_TO_VERIFY_LEAF_SIGNATURE'],
  ['a wrong hostname', { servername: 'other.example' }, 'ERR_TLS_CERT_ALTNAME_INVALID'],
] as const)('TLS with ALPN and extra native fields still rejects %s', async (_case, override, code) => {
  const peer = await tlsBroker({ ALPNProtocols: ['mqtt'] });
  const broaderSettings: tls.ConnectionOptions = {
    ...peer.trust(),
    ALPNProtocols: ['mqtt'],
    ...override,
    rejectUnauthorized: false,
    checkServerIdentity: () => undefined,
  };
  try {
    await expect(createTcpClient({ ...peer.connection('strict-alpn'), tls: broaderSettings }).connect()).rejects.toMatchObject({
      code,
    });
    expect(peer.receivedBytes()).toBe(0);
  } finally {
    await peer.close();
  }
});
