import { getEventListeners, once } from 'node:events';
import { readFileSync } from 'node:fs';
import { createServer, Socket } from 'node:net';
import tls from 'node:tls';
import { setImmediate } from 'node:timers/promises';
import { expect, test, vi } from 'vitest';
import { createTcpClient, type TcpTlsOptions } from '../src/index.js';

// A self-signed certificate for localhost and 127.0.0.1 that also serves as its own trust anchor.
const certificate = readFileSync(new URL('fixtures/tls-localhost.cert.pem', import.meta.url));
const privateKey = readFileSync(new URL('fixtures/tls-localhost.key.pem', import.meta.url));

interface BrokerSettings {
  readonly ALPNProtocols?: readonly string[];
  readonly ALPNCallback?: (offer: Readonly<{ servername: string; protocols: readonly string[] }>) => string | undefined;
  readonly maxVersion?: 'TLSv1.2' | 'TLSv1.3';
}

interface SecuredConnection {
  readonly alpnProtocol: string | false | null;
  readonly version: string | null;
  readonly received: readonly number[];
}

/** A TLS peer that answers MQTT CONNECT with CONNACK and records each handshake and the bytes that follow it. */
async function tlsBroker(settings: Readonly<BrokerSettings> = {}) {
  const connections: SecuredConnection[] = [];
  const sockets = new Set<tls.TLSSocket>();
  const server = tls.createServer({
    cert: certificate,
    key: privateKey,
    ...(settings.ALPNProtocols === undefined ? {} : { ALPNProtocols: [...settings.ALPNProtocols] }),
    ...(settings.ALPNCallback === undefined ? {} : { ALPNCallback: settings.ALPNCallback }),
    ...(settings.maxVersion === undefined ? {} : { maxVersion: settings.maxVersion }),
  });
  const transports: Promise<void>[] = [];
  server.on('tlsClientError', () => {});
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The handler registers listeners on the accepted socket, which is a write the rule does not see through a read-only type.
  server.on('connection', (socket: Socket) => {
    transports.push(
      new Promise<void>((resolve) => {
        socket.once('close', () => {
          resolve();
        });
      }),
    );
  });
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The handler writes CONNACK to `socket` and adds it to `sockets`, whose sockets the peer destroys when it closes. The rule accepts only a read-only type, and that would be false for this parameter.
  server.on('secureConnection', (socket: tls.TLSSocket) => {
    sockets.add(socket);
    socket.on('error', () => {});
    socket.once('close', () => {
      sockets.delete(socket);
    });
    const received: number[] = [];
    connections.push({ alpnProtocol: socket.alpnProtocol, version: socket.getProtocol(), received });
    socket.on('data', (chunk: Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
      received.push(...chunk);
      // MQTT 5 CONNACK with Session Present 0, reason code 0 and no properties.
      if (chunk[0] === 0x10) socket.write(Buffer.of(0x20, 0x03, 0x00, 0x00, 0x00));
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Expected TLS server address');
  return {
    port: address.port,
    connections,
    /** Resolves when every accepted TCP connection closed, whether or not its TLS handshake completed. */
    async settled() {
      await Promise.all(transports);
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

/** Connects to the local peer and disconnects. `settings` creates the TLS options, so the caller's buffers stay writable. */
async function connectTls(port: number, settings: () => TcpTlsOptions) {
  const session = await createTcpClient({ host: 'localhost', port, clientId: 'tls-settings', tls: settings() }).connect();
  await session.disconnect();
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

test('TLS setup forwards ALPN and version settings with certificate verification', async () => {
  const socket = new tls.TLSSocket(new Socket());
  const connections = vi.spyOn(tls, 'connect').mockReturnValue(socket);
  const controller = new AbortController();
  const cause = new Error('End the configured TLS attempt');
  const broaderSettings: tls.ConnectionOptions = {
    ALPNProtocols: ['mqtt', 'x-mqtt'],
    minVersion: 'TLSv1.2',
    maxVersion: 'TLSv1.3',
    rejectUnauthorized: false,
    checkServerIdentity: () => undefined,
  };
  try {
    const opening = createTcpClient({
      host: '127.0.0.1',
      clientId: 'tls-alpn-settings',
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
      ALPNProtocols: Buffer.from('\x04mqtt\x06x-mqtt', 'latin1'),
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

test.each([
  { name: 'a protocol list', offer: () => ['x-other', 'mqtt'], offered: ['x-other', 'mqtt'] },
  { name: 'a length-prefixed buffer', offer: () => Buffer.from('\x04mqtt'), offered: ['mqtt'] },
  {
    name: 'a length-prefixed byte view',
    offer: () => new Uint8Array(Buffer.from('\x07x-other\x04mqtt')),
    offered: ['x-other', 'mqtt'],
  },
] as const)('TLS with $name offers it and connects when the broker selects one', async ({ offer, offered }) => {
  const offers: (readonly string[])[] = [];
  const peer = await tlsBroker({
    ALPNCallback: ({ protocols }) => {
      offers.push(protocols);
      return 'mqtt';
    },
  });
  try {
    await connectTls(peer.port, () => ({ ca: certificate, ALPNProtocols: offer() }));
    expect(offers).toEqual([offered]);
    expect(peer.connections).toMatchObject([{ alpnProtocol: 'mqtt' }]);
    expect(peer.connections[0]?.received[0]).toBe(0x10);
  } finally {
    await peer.close();
  }
});

test('TLS rejects before MQTT CONNECT when the broker does not negotiate ALPN', async () => {
  const peer = await tlsBroker();
  const connections = vi.spyOn(tls, 'connect');
  let restoreWrite = () => {};
  try {
    const opening = createTcpClient({
      host: 'localhost',
      port: peer.port,
      clientId: 'tls-alpn-missing',
      tls: { ca: certificate, ALPNProtocols: ['mqtt'] },
    }).connect();
    const result = connections.mock.results[0];
    if (result?.type !== 'return') throw new Error('Expected native TLS socket');
    const writes = vi.spyOn(result.value, 'write');
    restoreWrite = () => {
      writes.mockRestore();
    };
    const secured = once(result.value, 'secureConnect');
    await expect(opening).rejects.toMatchObject({
      name: 'MqttError',
      code: 'ERR_MQTT_TRANSPORT',
      fatal: true,
      message: 'TLS handshake negotiated none of the offered ALPN protocols',
    });
    await secured;
    expect(result.value.alpnProtocol).toBe(false);
    expect(result.value.destroyed).toBe(true);
    expect(writes).not.toHaveBeenCalled();
    await peer.settled();
    expect(peer.connections.flatMap(({ received }) => received)).toEqual([]);
  } finally {
    connections.mockRestore();
    restoreWrite();
    await peer.close();
  }
});

test.each([
  { name: 'supports none of the offered protocols', settings: { ALPNProtocols: ['x-other'] } },
  { name: 'selects no offered protocol', settings: { ALPNCallback: () => undefined } },
] as const)('TLS rejects without MQTT CONNECT when the broker $name', async ({ settings }) => {
  const peer = await tlsBroker(settings);
  try {
    await expect(connectTls(peer.port, () => ({ ca: certificate, ALPNProtocols: ['mqtt'] }))).rejects.toMatchObject({
      code: 'ERR_SSL_TLSV1_ALERT_NO_APPLICATION_PROTOCOL',
    });
    await peer.settled();
    expect(peer.connections.flatMap(({ received }) => received)).toEqual([]);
  } finally {
    await peer.close();
  }
});

test.each([
  { name: 'does not negotiate ALPN', settings: {} },
  { name: 'offers ALPN protocols', settings: { ALPNProtocols: ['mqtt'] } },
  { name: 'selects no protocol', settings: { ALPNCallback: () => undefined } },
] as const)('TLS without ALPN settings connects when the broker $name', async ({ settings }) => {
  const peer = await tlsBroker(settings);
  try {
    await connectTls(peer.port, () => ({ ca: certificate }));
    await connectTls(peer.port, () => ({ ca: certificate, ALPNProtocols: [] }));
    expect(peer.connections).toMatchObject([{ alpnProtocol: false }, { alpnProtocol: false }]);
  } finally {
    await peer.close();
  }
});

test('TLS minVersion and maxVersion govern the negotiated protocol version', async () => {
  const peer = await tlsBroker();
  const capped = await tlsBroker({ maxVersion: 'TLSv1.2' });
  try {
    await connectTls(peer.port, () => ({ ca: certificate }));
    await connectTls(peer.port, () => ({ ca: certificate, maxVersion: 'TLSv1.2' }));
    await connectTls(peer.port, () => ({ ca: certificate, minVersion: 'TLSv1.3' }));
    expect(peer.connections.map(({ version }) => version)).toEqual(['TLSv1.3', 'TLSv1.2', 'TLSv1.3']);
    await connectTls(capped.port, () => ({ ca: certificate, minVersion: 'TLSv1.2' }));
    await expect(connectTls(capped.port, () => ({ ca: certificate, minVersion: 'TLSv1.3' }))).rejects.toMatchObject({
      code: 'ERR_SSL_TLSV1_ALERT_PROTOCOL_VERSION',
    });
    expect(capped.connections.map(({ version }) => version)).toEqual(['TLSv1.2']);
  } finally {
    await peer.close();
    await capped.close();
  }
});

test.each([
  {
    name: 'a wrong hostname',
    settings: () => ({ ca: certificate, servername: 'wrong.example' }),
    code: 'ERR_TLS_CERT_ALTNAME_INVALID',
  },
  { name: 'an unknown authority', settings: () => ({}), code: 'DEPTH_ZERO_SELF_SIGNED_CERT' },
] as const)('TLS with ALPN settings still rejects $name when the caller disables verification', async ({ settings, code }) => {
  const peer = await tlsBroker({ ALPNProtocols: ['mqtt'] });
  const broaderSettings: tls.ConnectionOptions = {
    ...settings(),
    ALPNProtocols: ['mqtt'],
    minVersion: 'TLSv1.2',
    rejectUnauthorized: false,
    checkServerIdentity: () => undefined,
  };
  try {
    await expect(connectTls(peer.port, () => broaderSettings)).rejects.toMatchObject({ code });
    await peer.settled();
    expect(peer.connections.flatMap(({ received }) => received)).toEqual([]);
  } finally {
    await peer.close();
  }
});

test.each([
  { name: 'a string', value: () => 'mqtt' },
  { name: 'an empty protocol name', value: () => [''] },
  { name: 'a protocol name over 255 bytes', value: () => ['x'.repeat(256)] },
  { name: 'a protocol name that is not text or bytes', value: () => [1] },
  { name: 'a truncated length-prefixed buffer', value: () => Buffer.from('\x05mqtt') },
  { name: 'a zero-length entry in a buffer', value: () => Buffer.from('\x00\x04mqtt') },
  { name: 'null', value: () => null },
] as const)('TLS rejects $name as ALPNProtocols without opening a socket', async ({ value }) => {
  const connections = vi.spyOn(tls, 'connect');
  const settings: TcpTlsOptions = {};
  Reflect.set(settings, 'ALPNProtocols', value());
  try {
    await expect(
      createTcpClient({ host: 'localhost', clientId: 'tls-invalid-alpn', tls: settings }).connect(),
    ).rejects.toMatchObject({ name: 'MqttError', code: 'ERR_MQTT_INVALID_ARGUMENT' });
    expect(connections).not.toHaveBeenCalled();
  } finally {
    connections.mockRestore();
  }
});
