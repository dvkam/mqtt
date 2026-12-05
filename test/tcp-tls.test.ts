import { getEventListeners, once } from 'node:events';
import { readFileSync } from 'node:fs';
import { createServer, Socket } from 'node:net';
import tls from 'node:tls';
import { setImmediate } from 'node:timers/promises';
import { generate } from 'mqtt-packet';
import { expect, test, vi } from 'vitest';
import { createTcpClient } from '../src/index.js';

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

const tlsKey = readFileSync(new URL('fixtures/tls/localhost-key.pem', import.meta.url));
const tlsCertificate = readFileSync(new URL('fixtures/tls/localhost-cert.pem', import.meta.url));

/** A TLS broker that answers MQTT CONNECT with CONNACK and records what each handshake negotiated. */
async function tlsBroker(settings: Readonly<{ alpn?: readonly string[]; maxVersion?: tls.SecureVersion }> = {}) {
  const sockets = new Set<tls.TLSSocket>();
  const handshakes: { alpnProtocol: string | false | null; version: string | null }[] = [];
  const received: Buffer[] = [];
  const closed = { count: 0 };
  const server = tls.createServer({
    key: tlsKey,
    cert: tlsCertificate,
    ALPNProtocols: settings.alpn === undefined ? undefined : [...settings.alpn],
    maxVersion: settings.maxVersion,
  });
  // A client that rejects the handshake can close before the server completes it, so closes count raw connections.
  server.on('connection', (socket: unknown) => {
    if (!(socket instanceof Socket)) throw new Error('Expected accepted TCP socket');
    socket.once('close', () => {
      closed.count++;
    });
  });
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The handler writes CONNACK to `socket` and adds it to `sockets`, which the fixture destroys when it closes. The rule accepts only a read-only type, and that would be false for this parameter.
  server.on('secureConnection', (socket: tls.TLSSocket) => {
    sockets.add(socket);
    handshakes.push({ alpnProtocol: socket.alpnProtocol, version: socket.getProtocol() });
    socket.on('error', () => {});
    socket.on('close', () => {
      sockets.delete(socket);
    });
    socket.on('data', (chunk: string | Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
      received.push(Buffer.from(chunk));
      if (chunk[0] === 0x10)
        socket.write(generate({ cmd: 'connack', reasonCode: 0, sessionPresent: false }, { protocolVersion: 5 }));
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Expected TCP server address');
  return {
    port: address.port,
    handshakes,
    received,
    closed,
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

test('TLS offers ALPN protocols and the version range in the handshake', async () => {
  const peer = await tlsBroker({ alpn: ['mqtt'] });
  try {
    const client = await createTcpClient({
      host: 'localhost',
      port: peer.port,
      clientId: 'tls-alpn',
      tls: { ca: tlsCertificate, ALPNProtocols: ['x-unknown', 'mqtt'], minVersion: 'TLSv1.2', maxVersion: 'TLSv1.2' },
    }).connect();
    await client.disconnect();
    expect(peer.handshakes).toEqual([{ alpnProtocol: 'mqtt', version: 'TLSv1.2' }]);
    expect(peer.received[0]?.[0]).toBe(0x10);
  } finally {
    await peer.close();
  }
});

test('TLS accepts ALPN protocols in wire format from a view into a larger buffer', async () => {
  const peer = await tlsBroker({ alpn: ['mqtt'] });
  const backing = Buffer.from('\xff\x02h2\x04mqtt\xff', 'latin1');
  const wire = new Uint8Array(backing.buffer, backing.byteOffset + 1, backing.length - 2);
  try {
    const client = await createTcpClient({
      host: '127.0.0.1',
      port: peer.port,
      clientId: 'tls-alpn-wire',
      tls: { ca: tlsCertificate, ALPNProtocols: wire },
    }).connect();
    await client.disconnect();
    expect(peer.handshakes).toEqual([{ alpnProtocol: 'mqtt', version: 'TLSv1.3' }]);
    expect(backing).toEqual(Buffer.from('\xff\x02h2\x04mqtt\xff', 'latin1'));
  } finally {
    await peer.close();
  }
});

test('TLS fails before MQTT CONNECT when a server without ALPN ignores the requested protocols', async () => {
  const peer = await tlsBroker();
  try {
    await expect(
      createTcpClient({
        host: 'localhost',
        port: peer.port,
        clientId: 'tls-alpn-ignored',
        tls: { ca: tlsCertificate, ALPNProtocols: ['mqtt'] },
      }).connect(),
    ).rejects.toMatchObject({
      message: 'TLS server did not select an offered ALPN protocol',
      code: 'ERR_MQTT_TRANSPORT',
      fatal: true,
    });
    await vi.waitFor(() => {
      expect(peer.closed.count).toBe(1);
    });
    expect(peer.received).toEqual([]);
  } finally {
    await peer.close();
  }
});

test('TLS fails before MQTT CONNECT when the selected ALPN protocol was not offered', async () => {
  const socket = new tls.TLSSocket(new Socket());
  const connections = vi.spyOn(tls, 'connect').mockReturnValue(socket);
  const writes = vi.spyOn(socket, 'write');
  try {
    const opening = createTcpClient({
      host: 'broker.example',
      clientId: 'tls-alpn-unoffered',
      tls: { ALPNProtocols: ['mqtt'] },
    })
      .connect()
      .catch((reason: unknown) => reason);
    socket.alpnProtocol = 'h2';
    socket.emit('secureConnect');
    expect(await opening).toMatchObject({
      message: 'TLS server did not select an offered ALPN protocol',
      code: 'ERR_MQTT_TRANSPORT',
    });
    expect(writes).not.toHaveBeenCalled();
    expect(socket.destroyed).toBe(true);
  } finally {
    connections.mockRestore();
    socket.destroy();
  }
});

test.each([
  ['no ALPN setting', undefined],
  ['an empty ALPN list', []],
] as const)('TLS with %s connects to a server that negotiates no ALPN protocol', async (_name, ALPNProtocols) => {
  const peer = await tlsBroker();
  try {
    const client = await createTcpClient({
      host: 'localhost',
      port: peer.port,
      clientId: 'tls-without-alpn',
      tls: { ca: tlsCertificate, ALPNProtocols },
    }).connect();
    await client.disconnect();
    expect(peer.handshakes).toEqual([{ alpnProtocol: false, version: 'TLSv1.3' }]);
    expect(peer.received[0]?.[0]).toBe(0x10);
  } finally {
    await peer.close();
  }
});

test('TLS minVersion rejects a server below it before MQTT CONNECT', async () => {
  const peer = await tlsBroker({ maxVersion: 'TLSv1.2' });
  try {
    await expect(
      createTcpClient({
        host: 'localhost',
        port: peer.port,
        clientId: 'tls-min-version',
        tls: { ca: tlsCertificate, minVersion: 'TLSv1.3' },
      }).connect(),
    ).rejects.toMatchObject({ code: 'ERR_SSL_TLSV1_ALERT_PROTOCOL_VERSION' });
    expect(peer.handshakes).toEqual([]);
    expect(peer.received).toEqual([]);
  } finally {
    await peer.close();
  }
});

test.each([
  ['an untrusted certificate', false, undefined, 'DEPTH_ZERO_SELF_SIGNED_CERT'],
  ['a mismatched host name', true, 'broker.example', 'ERR_TLS_CERT_ALTNAME_INVALID'],
] as const)('TLS with ALPN and broader native settings still rejects %s', async (_name, trusted, servername, code) => {
  const peer = await tlsBroker({ alpn: ['mqtt'] });
  const broaderSettings: tls.ConnectionOptions = {
    ca: trusted ? tlsCertificate : undefined,
    servername,
    ALPNProtocols: ['mqtt'],
    rejectUnauthorized: false,
    checkServerIdentity: () => undefined,
  };
  try {
    await expect(
      createTcpClient({ host: 'localhost', port: peer.port, clientId: 'tls-verification', tls: broaderSettings }).connect(),
    ).rejects.toMatchObject({ code });
    await vi.waitFor(() => {
      expect(peer.closed.count).toBe(1);
    });
    expect(peer.received).toEqual([]);
  } finally {
    await peer.close();
  }
});

test('TLS joins ALPN protocol bytes into the wire format that Node accepts', async () => {
  const peer = await tlsBroker({ alpn: ['mqtt'] });
  const protocols = [new TextEncoder().encode('h2'), new TextEncoder().encode('mqtt')];
  const connections = vi.spyOn(tls, 'connect');
  try {
    const client = await createTcpClient({
      host: 'localhost',
      port: peer.port,
      clientId: 'tls-alpn-bytes',
      tls: { ca: tlsCertificate, ALPNProtocols: protocols },
    }).connect();
    await client.disconnect();
    expect(connections.mock.calls[0]?.[0]).toMatchObject({ ALPNProtocols: Buffer.from('\x02h2\x04mqtt', 'latin1') });
    expect(peer.handshakes).toEqual([{ alpnProtocol: 'mqtt', version: 'TLSv1.3' }]);
  } finally {
    connections.mockRestore();
    await peer.close();
  }
});

test('TLS setup forwards ALPN and version settings only when they are given', async () => {
  const connections = vi.spyOn(tls, 'connect').mockImplementation(() => new tls.TLSSocket(new Socket()));
  const controller = new AbortController();
  const cause = new Error('End the configured TLS attempts');
  const ALPNProtocols = ['mqtt'];
  const base = { host: 'broker.example', clientId: 'tls-forwarding', signal: controller.signal };
  try {
    const openings = [
      createTcpClient({ ...base, tls: { ALPNProtocols, minVersion: 'TLSv1.2', maxVersion: 'TLSv1.3' } })
        .connect()
        .catch((reason: unknown) => reason),
      createTcpClient({ ...base, tls: { ALPNProtocols: [], minVersion: undefined, maxVersion: undefined } })
        .connect()
        .catch((reason: unknown) => reason),
    ];
    await setImmediate();
    const defaults = {
      host: 'broker.example',
      port: 8883,
      ca: undefined,
      cert: undefined,
      key: undefined,
      servername: 'broker.example',
      rejectUnauthorized: true,
    };
    expect(connections.mock.calls).toEqual([
      [{ ...defaults, ALPNProtocols, minVersion: 'TLSv1.2', maxVersion: 'TLSv1.3' }],
      [defaults],
    ]);
    const [forwarded]: readonly unknown[] = connections.mock.calls[0] ?? [];
    if (typeof forwarded !== 'object' || forwarded === null) throw new Error('Expected TLS connection options');
    expect('ALPNProtocols' in forwarded && forwarded.ALPNProtocols).toBe(ALPNProtocols);
    expect(Object.keys(connections.mock.calls[1]?.[0] ?? {}).sort()).toEqual(Object.keys(defaults).sort());
    controller.abort(cause);
    expect(await Promise.all(openings)).toEqual([cause, cause]);
  } finally {
    controller.abort(cause);
    for (const result of connections.mock.results) if (result.type === 'return') result.value.destroy();
    connections.mockRestore();
  }
});

test('TLS rejects an invalid ALPNProtocols value from a JavaScript caller before opening a socket', async () => {
  const connections = vi.spyOn(tls, 'connect');
  try {
    for (const ALPNProtocols of [5, 'mqtt', [1], ['mqtt', new Uint8Array([4])], [new Uint8Array(0)], [new Uint8Array(256)]]) {
      const settings: Record<string, unknown> = { ALPNProtocols };
      await expect(
        createTcpClient({ host: 'localhost', clientId: 'tls-invalid-alpn', tls: settings }).connect(),
      ).rejects.toMatchObject({
        message:
          'TLS ALPNProtocols must be a Uint8Array in ALPN wire format or an array of protocol names or of 1 to 255 bytes each',
        code: 'ERR_MQTT_INVALID_ARGUMENT',
      });
    }
    expect(connections).not.toHaveBeenCalled();
  } finally {
    connections.mockRestore();
  }
});
