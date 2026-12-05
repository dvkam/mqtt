import { execFileSync } from 'node:child_process';
import { getEventListeners, once } from 'node:events';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { createServer, Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import tls from 'node:tls';
import { setImmediate, setTimeout as delay } from 'node:timers/promises';
import { generate } from 'mqtt-packet';
import { expect, test, vi } from 'vitest';
import { createTcpClient } from '../src/index.js';

/** A self-signed broker certificate for 127.0.0.1, generated once for this file. */
function brokerCertificate(): { readonly key: Buffer; readonly cert: Buffer } {
  const directory = mkdtempSync(join(tmpdir(), 'mqtt-tls-'));
  try {
    const keyPath = join(directory, 'key.pem');
    const certPath = join(directory, 'cert.pem');
    execFileSync(
      'openssl',
      ['req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1', '-subj', '/CN=localhost'].concat([
        '-addext',
        'subjectAltName=DNS:localhost,IP:127.0.0.1',
        '-keyout',
        keyPath,
        '-out',
        certPath,
      ]),
      { stdio: 'ignore' },
    );
    return { key: readFileSync(keyPath), cert: readFileSync(certPath) };
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

const certificate = brokerCertificate();

/** The `code` of a native error, or an empty string. */
function errorCode(error: unknown): string {
  const code: unknown = error instanceof Error && 'code' in error ? error.code : undefined;
  return typeof code === 'string' ? code : '';
}

interface BrokerSettings {
  readonly ALPNProtocols?: readonly string[];
  readonly minVersion?: tls.SecureVersion;
  readonly maxVersion?: tls.SecureVersion;
}

/** A TLS peer that counts the application bytes of each connection and answers the first one with a CONNACK. */
async function tlsBroker(settings: BrokerSettings = {}) {
  const server = tls.createServer({ key: certificate.key, cert: certificate.cert, ...settings });
  const sockets = new Set<tls.TLSSocket>();
  let secureConnections = 0;
  server.on('secureConnection', () => {
    secureConnections++;
  });
  server.on('tlsClientError', () => {});
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Expected TLS server address');
  return {
    port: address.port,
    secureConnections: () => secureConnections,
    /** The next connection that completes its handshake. Call it before the client connects. */
    async next() {
      const acceptedArguments: readonly unknown[] = await once(server, 'secureConnection');
      const socket = acceptedArguments[0];
      if (!(socket instanceof tls.TLSSocket)) throw new Error('Expected accepted TLS socket');
      sockets.add(socket);
      const closed = once(socket, 'close').then(() => {});
      let received = 0;
      socket.on('error', () => {});
      socket.on('data', (chunk: string | Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
        if (received === 0)
          socket.write(generate({ cmd: 'connack', reasonCode: 0, sessionPresent: false }, { protocolVersion: 5 }));
        received += chunk.length;
      });
      return { socket, closed, received: () => received };
    },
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
  const ALPNProtocols = ['mqtt'];
  const broaderSettings: tls.ConnectionOptions = {
    ca,
    ALPNProtocols,
    minVersion: 'TLSv1.2',
    maxVersion: 'TLSv1.3',
    rejectUnauthorized: false,
    checkServerIdentity: () => undefined,
    secureContext: tls.createSecureContext(),
    secureProtocol: 'TLSv1_method',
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
      ALPNProtocols,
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

test('TLS setup without the new settings leaves Node to choose ALPN and protocol versions', async () => {
  const socket = new tls.TLSSocket(new Socket());
  const connections = vi.spyOn(tls, 'connect').mockReturnValue(socket);
  const controller = new AbortController();
  const cause = new Error('End the default TLS attempt');
  try {
    const opening = createTcpClient({ host: '127.0.0.1', clientId: 'default-tls-settings', tls: {}, signal: controller.signal })
      .connect()
      .catch((reason: unknown) => reason);
    expect(connections).toHaveBeenCalledExactlyOnceWith({
      host: '127.0.0.1',
      port: 8883,
      ca: undefined,
      cert: undefined,
      key: undefined,
      ALPNProtocols: undefined,
      minVersion: undefined,
      maxVersion: undefined,
      servername: undefined,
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

test.each([
  ['a protocol list', ['x-unknown', 'mqtt'], 'list', ['mqtt']],
  ['a wire-format buffer', ['x-unknown', 'mqtt'], 'wire', ['mqtt']],
  ['a protocol name outside ASCII', ['mqtt-\u00fc'], 'list', ['mqtt-\u00fc']],
] as const)('TLS ALPN with %s connects after the broker selects an offered protocol', async (_name, names, form, selectable) => {
  const offered =
    form === 'list'
      ? names
      : Buffer.concat(names.map((name) => Buffer.concat([Buffer.from([Buffer.byteLength(name)]), Buffer.from(name)])));
  const broker = await tlsBroker({ ALPNProtocols: selectable });
  try {
    const peer = broker.next();
    const session = await createTcpClient({
      host: '127.0.0.1',
      port: broker.port,
      clientId: 'tls-alpn',
      tls: { ca: certificate.cert, ALPNProtocols: offered },
    }).connect();
    const accepted = await peer;
    // Node reports the selected protocol as a Latin-1 string of its UTF-8 bytes.
    expect(accepted.socket.alpnProtocol).toBe(Buffer.from(selectable[0]).toString('latin1'));
    expect(accepted.received()).toBeGreaterThan(0);
    await session.disconnect();
  } finally {
    await broker.close();
  }
});

test('requested ALPN fails before MQTT CONNECT when the broker negotiates no protocol', async () => {
  const broker = await tlsBroker();
  const connections = vi.spyOn(tls, 'connect');
  try {
    const peer = broker.next();
    const opening = createTcpClient({
      host: '127.0.0.1',
      port: broker.port,
      clientId: 'tls-alpn-missing',
      tls: { ca: certificate.cert, ALPNProtocols: ['mqtt'] },
    })
      .connect()
      .catch((reason: unknown) => reason);
    const result = connections.mock.results[0];
    if (result?.type !== 'return') throw new Error('Expected native TLS socket');
    const writes = vi.spyOn(result.value, 'write');
    expect(await opening).toMatchObject({
      code: 'ERR_MQTT_TRANSPORT',
      message: 'TLS server negotiated none of the offered ALPN protocols',
      fatal: true,
    });
    // The broker sees the connection only when the client's Finished message arrived before the socket closed.
    const accepted = await Promise.race([peer, delay(100).then(() => undefined)]);
    if (accepted !== undefined) await accepted.closed;
    expect(accepted?.received() ?? 0).toBe(0);
    expect(writes).not.toHaveBeenCalled();
    expect(result.value.destroyed).toBe(true);
  } finally {
    connections.mockRestore();
    await broker.close();
  }
});

test('TLS rejects a selected ALPN protocol that the client did not offer', async () => {
  const socket = new tls.TLSSocket(new Socket());
  const connections = vi.spyOn(tls, 'connect').mockReturnValue(socket);
  const writes = vi.spyOn(socket, 'write');
  try {
    const opening = createTcpClient({ host: 'broker.example', clientId: 'tls-alpn-foreign', tls: { ALPNProtocols: ['mqtt'] } })
      .connect()
      .catch((reason: unknown) => reason);
    socket.alpnProtocol = 'h2';
    socket.emit('secureConnect');
    expect(await opening).toMatchObject({
      code: 'ERR_MQTT_TRANSPORT',
      message: 'TLS server negotiated none of the offered ALPN protocols',
    });
    expect(writes).not.toHaveBeenCalled();
    expect(socket.destroyed).toBe(true);
  } finally {
    connections.mockRestore();
    socket.destroy();
  }
});

test.each([
  ['no protocol list', undefined],
  ['an empty protocol list', []],
] as const)('TLS with %s connects to a broker without ALPN', async (_name, ALPNProtocols) => {
  const broker = await tlsBroker();
  try {
    const peer = broker.next();
    const session = await createTcpClient({
      host: '127.0.0.1',
      port: broker.port,
      clientId: 'tls-no-alpn',
      tls: { ca: certificate.cert, ALPNProtocols },
    }).connect();
    expect((await peer).socket.alpnProtocol).toBe(false);
    await session.disconnect();
  } finally {
    await broker.close();
  }
});

test.each([
  ['maxVersion TLSv1.2', { maxVersion: 'TLSv1.2' }, 'TLSv1.2'],
  ['minVersion TLSv1.3', { minVersion: 'TLSv1.3' }, 'TLSv1.3'],
] as const)('TLS %s governs the negotiated protocol version', async (_name, versions, negotiated) => {
  const broker = await tlsBroker({ minVersion: 'TLSv1.2', maxVersion: 'TLSv1.3' });
  try {
    const peer = broker.next();
    const session = await createTcpClient({
      host: '127.0.0.1',
      port: broker.port,
      clientId: 'tls-version',
      tls: { ca: certificate.cert, ...versions },
    }).connect();
    expect((await peer).socket.getProtocol()).toBe(negotiated);
    await session.disconnect();
  } finally {
    await broker.close();
  }
});

test.each([
  ['a client maximum below the broker minimum', { maxVersion: 'TLSv1.2' }, { minVersion: 'TLSv1.3' }],
  ['a client minimum above the broker maximum', { minVersion: 'TLSv1.3' }, { maxVersion: 'TLSv1.2' }],
] as const)('TLS with %s fails the handshake before MQTT', async (_name, versions, brokerVersions) => {
  const broker = await tlsBroker(brokerVersions);
  try {
    const failure = await createTcpClient({
      host: '127.0.0.1',
      port: broker.port,
      clientId: 'tls-version-mismatch',
      tls: { ca: certificate.cert, ...versions },
    })
      .connect()
      .catch((reason: unknown) => reason);
    expect(errorCode(failure)).toMatch(/^ERR_SSL_/u);
    expect(broker.secureConnections()).toBe(0);
  } finally {
    await broker.close();
  }
});

test.each([
  ['an unknown authority', false, undefined, 'SELF_SIGNED'],
  ['a wrong host name', true, 'wrong.example', 'ERR_TLS_CERT_ALTNAME_INVALID'],
] as const)(
  'TLS rejects %s when the caller also supplies verification-disable fields',
  async (_name, trusted, servername, code) => {
    const broker = await tlsBroker({ ALPNProtocols: ['mqtt'] });
    const connections = vi.spyOn(tls, 'connect');
    const settings: tls.ConnectionOptions = {
      ca: trusted ? certificate.cert : undefined,
      servername,
      ALPNProtocols: ['mqtt'],
      rejectUnauthorized: false,
      checkServerIdentity: () => undefined,
      secureContext: tls.createSecureContext({ ca: certificate.cert }),
    };
    try {
      const opening = createTcpClient({ host: '127.0.0.1', port: broker.port, clientId: 'tls-verify', tls: settings })
        .connect()
        .catch((reason: unknown) => reason);
      const result = connections.mock.results[0];
      if (result?.type !== 'return') throw new Error('Expected native TLS socket');
      const writes = vi.spyOn(result.value, 'write');
      expect(errorCode(await opening)).toContain(code);
      expect(writes).not.toHaveBeenCalled();
    } finally {
      connections.mockRestore();
      await broker.close();
    }
  },
);
