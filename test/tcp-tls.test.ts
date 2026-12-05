import { getEventListeners, once } from 'node:events';
import { readFileSync } from 'node:fs';
import { createServer, Socket } from 'node:net';
import tls from 'node:tls';
import { setImmediate } from 'node:timers/promises';
import { generate } from 'mqtt-packet';
import { expect, test, vi } from 'vitest';
import { createTcpClient } from '../src/index.js';

// A self-signed certificate for localhost and 127.0.0.1 that also serves as its own authority. It expires in 2126.
const certificate = readFileSync(new URL('fixtures/tls/server.pem', import.meta.url));
const certificateKey = readFileSync(new URL('fixtures/tls/server.key', import.meta.url));
const connack = generate({ cmd: 'connack', reasonCode: 0, sessionPresent: false }, { protocolVersion: 5 });

/** A TLS peer that records each connection's negotiated settings and plaintext, and accepts the first MQTT CONNECT. */
async function tlsBroker(settings: Readonly<{ ALPNProtocols?: readonly string[]; maxVersion?: tls.SecureVersion }> = {}) {
  const server = tls.createServer({ ...settings, key: certificateKey, cert: certificate });
  const negotiated: { alpnProtocol: string | false | null; version: string | null }[] = [];
  const plaintext: Buffer[] = [];
  const peers = new Set<Socket>();
  let peersClosed = Promise.resolve();
  server.on('tlsClientError', () => {});
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The handler adds `socket` to `peers`, whose sockets `close` destroys. The rule accepts only a read-only type, and that would be false for this parameter.
  server.on('connection', (socket: Socket) => {
    peers.add(socket);
    socket.on('error', () => {});
    const closed = once(socket, 'close').then(() => {
      peers.delete(socket);
    });
    const earlier = peersClosed;
    peersClosed = Promise.all([earlier, closed]).then(() => {});
  });
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The handler writes CONNACK to `socket`. The rule accepts only a read-only type, and that would be false for this parameter.
  server.on('secureConnection', (socket: tls.TLSSocket) => {
    socket.on('error', () => {});
    negotiated.push({ alpnProtocol: socket.alpnProtocol, version: socket.getProtocol() });
    socket.on('data', (chunk: Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
      if (plaintext.length === 0 && chunk[0] === 0x10) socket.write(connack);
      plaintext.push(Buffer.from(chunk));
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Expected TLS server address');
  return {
    port: address.port,
    negotiated,
    plaintextBytes: () => Buffer.concat(plaintext),
    /** Resolves once every accepted TCP connection has closed. */
    peersClosed: async () => peersClosed,
    async close() {
      for (const peer of peers) peer.destroy();
      await new Promise<void>((resolve) => {
        server.close(() => {
          resolve();
        });
      });
    },
  };
}

function clientAt(port: number) {
  return { host: '127.0.0.1', port, clientId: 'tls-settings' };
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
    ALPNCallback: () => 'mqtt',
    secureProtocol: 'TLSv1_method',
    ciphers: 'NULL',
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
    expect(connections).toHaveBeenCalledOnce();
    expect(connections.mock.calls[0]?.[0]).toStrictEqual({
      ALPNProtocols: undefined,
      host: 'broker.example',
      port: 8883,
      ca,
      cert: undefined,
      key: undefined,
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

test('TLS setup forwards ALPN and version bounds and still requires certificate verification', async () => {
  const socket = new tls.TLSSocket(new Socket());
  const connections = vi.spyOn(tls, 'connect').mockReturnValue(socket);
  const controller = new AbortController();
  const cause = new Error('End the configured TLS attempt');
  const protocols = ['mqtt'];
  const broaderSettings: tls.ConnectionOptions = {
    ALPNProtocols: protocols,
    minVersion: 'TLSv1.2',
    maxVersion: 'TLSv1.3',
    rejectUnauthorized: false,
    checkServerIdentity: () => undefined,
  };
  try {
    const opening = createTcpClient({
      host: 'broker.example',
      clientId: 'strict-alpn-settings',
      tls: broaderSettings,
      signal: controller.signal,
    })
      .connect()
      .catch((reason: unknown) => reason);
    expect(connections).toHaveBeenCalledOnce();
    expect(connections.mock.calls[0]?.[0]).toStrictEqual({
      ALPNProtocols: protocols,
      host: 'broker.example',
      port: 8883,
      ca: undefined,
      cert: undefined,
      key: undefined,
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

test.each(['a name list', 'a wire-format list'] as const)(
  'TLS connects with %s when the server negotiates an offered protocol',
  async (form) => {
    const peer = await tlsBroker({ ALPNProtocols: ['mqtt'] });
    const protocols = form === 'a name list' ? ['other', 'mqtt'] : Buffer.from('\x05other\x04mqtt', 'latin1');
    try {
      const client = await createTcpClient({
        ...clientAt(peer.port),
        tls: { ca: certificate, ALPNProtocols: protocols },
      }).connect();
      expect(peer.negotiated).toEqual([{ alpnProtocol: 'mqtt', version: 'TLSv1.3' }]);
      expect(peer.plaintextBytes()[0]).toBe(0x10);
      await client.disconnect();
    } finally {
      await peer.close();
    }
  },
);

test('TLS rejects a requested ALPN that the server does not negotiate before sending MQTT CONNECT', async () => {
  const peer = await tlsBroker();
  try {
    await expect(
      createTcpClient({ ...clientAt(peer.port), tls: { ca: certificate, ALPNProtocols: ['mqtt'] } }).connect(),
    ).rejects.toMatchObject({
      message: 'TLS server negotiated no offered ALPN protocol',
      code: 'ERR_MQTT_TRANSPORT',
      fatal: true,
    });
    await peer.peersClosed();
    expect(peer.plaintextBytes()).toHaveLength(0);
  } finally {
    await peer.close();
  }
});

test.each(['an omitted', 'an empty'] as const)('TLS with %s ALPN list connects to a server that negotiates none', async (form) => {
  const peer = await tlsBroker();
  const tlsOptions = form === 'an empty' ? { ca: certificate, ALPNProtocols: [] } : { ca: certificate };
  try {
    const client = await createTcpClient({ ...clientAt(peer.port), tls: tlsOptions }).connect();
    expect(peer.negotiated).toEqual([{ alpnProtocol: false, version: 'TLSv1.3' }]);
    expect(peer.plaintextBytes()[0]).toBe(0x10);
    await client.disconnect();
  } finally {
    await peer.close();
  }
});

test('TLS rejects a negotiated protocol that the client did not offer and writes nothing', async () => {
  const socket = new tls.TLSSocket(new Socket());
  const connections = vi.spyOn(tls, 'connect').mockReturnValue(socket);
  const writes = vi.spyOn(socket, 'write');
  try {
    const opening = createTcpClient({
      host: 'broker.example',
      clientId: 'unoffered-alpn',
      tls: { ALPNProtocols: Buffer.from('\x04mqtt', 'latin1') },
    })
      .connect()
      .catch((reason: unknown) => reason);
    socket.alpnProtocol = 'mqt';
    socket.emit('secureConnect');
    expect(await opening).toMatchObject({ message: 'TLS server negotiated no offered ALPN protocol', code: 'ERR_MQTT_TRANSPORT' });
    expect(writes).not.toHaveBeenCalled();
    expect(socket.destroyed).toBe(true);
  } finally {
    connections.mockRestore();
    writes.mockRestore();
    socket.destroy();
  }
});

test('TLS version bounds govern the negotiated protocol version', async () => {
  const peer = await tlsBroker();
  try {
    const client = await createTcpClient({ ...clientAt(peer.port), tls: { ca: certificate, maxVersion: 'TLSv1.2' } }).connect();
    expect(peer.negotiated).toEqual([{ alpnProtocol: false, version: 'TLSv1.2' }]);
    await client.disconnect();
  } finally {
    await peer.close();
  }
  const olderPeer = await tlsBroker({ maxVersion: 'TLSv1.2' });
  try {
    await expect(
      createTcpClient({ ...clientAt(olderPeer.port), tls: { ca: certificate, minVersion: 'TLSv1.3' } }).connect(),
    ).rejects.toMatchObject({
      code: 'ERR_SSL_TLSV1_ALERT_PROTOCOL_VERSION',
    });
    await olderPeer.peersClosed();
    expect(olderPeer.negotiated).toHaveLength(0);
    expect(olderPeer.plaintextBytes()).toHaveLength(0);
  } finally {
    await olderPeer.close();
  }
});

test('TLS rejects an invalid version bound with the native error', async () => {
  const connections = vi.spyOn(tls, 'connect');
  const settings: tls.ConnectionOptions = {};
  // A JavaScript caller can pass a version name that the type rejects.
  Reflect.set(settings, 'minVersion', 'TLSv9');
  try {
    await expect(createTcpClient({ ...clientAt(1), tls: settings }).connect()).rejects.toMatchObject({
      code: 'ERR_TLS_INVALID_PROTOCOL_VERSION',
    });
    expect(connections).toHaveBeenCalledOnce();
  } finally {
    connections.mockRestore();
  }
});

test.each(['an untrusted certificate', 'a wrong server name'] as const)(
  'TLS with ALPN still rejects %s when the caller adds verification-disable fields',
  async (failure) => {
    const peer = await tlsBroker({ ALPNProtocols: ['mqtt'] });
    const broaderSettings: tls.ConnectionOptions = {
      ...(failure === 'a wrong server name' ? { ca: certificate, servername: 'other.example' } : {}),
      ALPNProtocols: ['mqtt'],
      rejectUnauthorized: false,
      checkServerIdentity: () => undefined,
    };
    const code = failure === 'a wrong server name' ? 'ERR_TLS_CERT_ALTNAME_INVALID' : 'DEPTH_ZERO_SELF_SIGNED_CERT';
    try {
      await expect(createTcpClient({ ...clientAt(peer.port), tls: broaderSettings }).connect()).rejects.toMatchObject({ code });
      await peer.peersClosed();
      expect(peer.plaintextBytes()).toHaveLength(0);
    } finally {
      await peer.close();
    }
  },
);
