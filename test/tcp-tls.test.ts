import { execFileSync } from 'node:child_process';
import { getEventListeners, on, once } from 'node:events';
import { mkdtempSync, readFileSync, rmSync } from 'node:fs';
import { createServer, Socket } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import tls from 'node:tls';
import { setImmediate } from 'node:timers/promises';
import { afterAll, beforeAll, describe, expect, test, vi } from 'vitest';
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
  const alpnProtocols = ['mqtt'];
  const broaderSettings: tls.ConnectionOptions = {
    ca,
    ALPNProtocols: alpnProtocols,
    minVersion: 'TLSv1.2',
    maxVersion: 'TLSv1.3',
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
      ALPNProtocols: alpnProtocols,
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

const mqtt5Connack = Buffer.from([0x20, 0x03, 0x00, 0x00, 0x00]);

interface TlsBrokerOptions {
  readonly key: string;
  readonly cert: string;
  readonly ALPNProtocols?: readonly string[];
  readonly minVersion?: tls.SecureVersion;
  readonly maxVersion?: tls.SecureVersion;
}

interface TlsBrokerHandle {
  readonly port: number;
  readonly receivedBytes: () => number;
  readonly negotiatedProtocol: () => string | null | undefined;
  readonly negotiatedAlpn: () => string | false | null | undefined;
  readonly close: () => Promise<void>;
}

async function startTlsMqttBroker(options: TlsBrokerOptions): Promise<TlsBrokerHandle> {
  const sockets = new Set<tls.TLSSocket>();
  const closing = new AbortController();
  let totalBytes = 0;
  let lastProtocol: string | null | undefined;
  let lastAlpn: string | false | null | undefined;
  const server = tls.createServer(options);
  server.on('tlsClientError', () => {});
  const acceptLoop = (async () => {
    try {
      for await (const args of on(server, 'secureConnection', { signal: closing.signal })) {
        const socket: unknown = Array.isArray(args) ? args[0] : undefined;
        if (!(socket instanceof tls.TLSSocket)) continue;
        lastProtocol = socket.getProtocol();
        lastAlpn = socket.alpnProtocol;
        sockets.add(socket);
        socket.on('error', () => {});
        socket.on('close', () => {
          sockets.delete(socket);
        });
        socket.on('data', (chunk: string | Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
          const bytes = typeof chunk === 'string' ? Buffer.from(chunk) : chunk;
          totalBytes += bytes.byteLength;
          if (bytes[0] === 0x10) {
            socket.write(mqtt5Connack);
          }
        });
      }
    } catch {
      // Stopped by closing.abort().
    }
  })();
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Expected TLS server address');
  return {
    port: address.port,
    receivedBytes: () => totalBytes,
    negotiatedProtocol: () => lastProtocol,
    negotiatedAlpn: () => lastAlpn,
    async close() {
      closing.abort();
      for (const socket of sockets) socket.destroy();
      await acceptLoop;
      await new Promise<void>((resolve) => {
        server.close(() => {
          resolve();
        });
      });
    },
  };
}

describe('TCP TLS ALPN and version options', () => {
  let fixtureDir = '';
  let key = '';
  let cert = '';

  beforeAll(() => {
    fixtureDir = mkdtempSync(join(tmpdir(), 'mqtt-tcp-tls-'));
    const keyPath = join(fixtureDir, 'server-key.pem');
    const certPath = join(fixtureDir, 'server-cert.pem');
    execFileSync(
      'openssl',
      [
        'req',
        '-x509',
        '-newkey',
        'rsa:2048',
        '-nodes',
        '-keyout',
        keyPath,
        '-out',
        certPath,
        '-days',
        '1',
        '-subj',
        '/CN=localhost',
        '-addext',
        'subjectAltName=DNS:localhost,IP:127.0.0.1',
      ],
      { stdio: 'ignore' },
    );
    key = readFileSync(keyPath, 'utf8');
    cert = readFileSync(certPath, 'utf8');
  });

  afterAll(() => {
    if (fixtureDir !== '') rmSync(fixtureDir, { recursive: true, force: true });
  });

  test('connects when an offered ALPN string protocol is negotiated', async () => {
    const broker = await startTlsMqttBroker({ key, cert, ALPNProtocols: ['mqtt'] });
    try {
      const session = await createTcpClient({
        host: '127.0.0.1',
        port: broker.port,
        clientId: 'alpn-match',
        tls: { ca: cert, ALPNProtocols: ['x-amzn-mqtt-ca', 'mqtt'] },
      }).connect();
      expect(broker.negotiatedAlpn()).toBe('mqtt');
      await session.disconnect();
    } finally {
      await broker.close();
    }
  });

  test('connects when an offered wire-encoded ALPN protocol is negotiated', async () => {
    const broker = await startTlsMqttBroker({ key, cert, ALPNProtocols: ['mqtt'] });
    const padded = new Uint8Array([0xff, 4, 0x6d, 0x71, 0x74, 0x74, 0xff]);
    const wireAlpn = padded.subarray(1, 6);
    try {
      const session = await createTcpClient({
        host: '127.0.0.1',
        port: broker.port,
        clientId: 'alpn-wire-match',
        tls: { ca: cert, ALPNProtocols: wireAlpn },
      }).connect();
      expect(broker.negotiatedAlpn()).toBe('mqtt');
      await session.disconnect();
    } finally {
      await broker.close();
    }
  });

  test('fails before sending MQTT CONNECT when ALPN is offered but the server does not negotiate it', async () => {
    const broker = await startTlsMqttBroker({ key, cert });
    const controller = new AbortController();
    try {
      const error: unknown = await createTcpClient({
        host: '127.0.0.1',
        port: broker.port,
        clientId: 'alpn-missing',
        signal: controller.signal,
        tls: { ca: cert, ALPNProtocols: ['mqtt'] },
      })
        .connect()
        .catch((reason: unknown) => reason);
      expect(error).toMatchObject({ code: 'ERR_MQTT_TRANSPORT', fatal: true });
      expect(getEventListeners(controller.signal, 'abort')).toHaveLength(0);
      await setImmediate();
      expect(broker.receivedBytes()).toBe(0);
    } finally {
      await broker.close();
    }
  });

  test('fails before sending MQTT CONNECT when wire-encoded ALPN is offered but not negotiated', async () => {
    const broker = await startTlsMqttBroker({ key, cert });
    try {
      const error: unknown = await createTcpClient({
        host: '127.0.0.1',
        port: broker.port,
        clientId: 'alpn-wire-missing',
        tls: { ca: cert, ALPNProtocols: Buffer.from('\x04mqtt') },
      })
        .connect()
        .catch((reason: unknown) => reason);
      expect(error).toMatchObject({ code: 'ERR_MQTT_TRANSPORT', fatal: true });
      await setImmediate();
      expect(broker.receivedBytes()).toBe(0);
    } finally {
      await broker.close();
    }
  });

  test('fails before sending MQTT CONNECT when the server only supports a different ALPN protocol', async () => {
    const broker = await startTlsMqttBroker({ key, cert, ALPNProtocols: ['h2'] });
    try {
      const error: unknown = await createTcpClient({
        host: '127.0.0.1',
        port: broker.port,
        clientId: 'alpn-mismatch',
        tls: { ca: cert, ALPNProtocols: ['mqtt'] },
      })
        .connect()
        .catch((reason: unknown) => reason);
      expect(error).toBeInstanceOf(Error);
      await setImmediate();
      expect(broker.receivedBytes()).toBe(0);
    } finally {
      await broker.close();
    }
  });

  test('connects to a server without ALPN when the client did not request ALPN', async () => {
    const broker = await startTlsMqttBroker({ key, cert });
    try {
      const session = await createTcpClient({
        host: '127.0.0.1',
        port: broker.port,
        clientId: 'no-alpn-requested',
        tls: { ca: cert },
      }).connect();
      expect(broker.negotiatedAlpn()).toBe(false);
      await session.disconnect();
    } finally {
      await broker.close();
    }
  });

  test.each(['TLSv1.2', 'TLSv1.3'] as const)('pins the TLS handshake to %s via minVersion and maxVersion', async (version) => {
    const broker = await startTlsMqttBroker({ key, cert });
    try {
      const session = await createTcpClient({
        host: '127.0.0.1',
        port: broker.port,
        clientId: 'tls-version-pin',
        tls: { ca: cert, minVersion: version, maxVersion: version },
      }).connect();
      expect(broker.negotiatedProtocol()).toBe(version);
      await session.disconnect();
    } finally {
      await broker.close();
    }
  });

  test('fails the handshake when maxVersion is below the server minVersion', async () => {
    const broker = await startTlsMqttBroker({ key, cert, minVersion: 'TLSv1.3' });
    try {
      const error: unknown = await createTcpClient({
        host: '127.0.0.1',
        port: broker.port,
        clientId: 'tls-max-version-mismatch',
        tls: { ca: cert, maxVersion: 'TLSv1.2' },
      })
        .connect()
        .catch((reason: unknown) => reason);
      expect(error).toBeInstanceOf(Error);
      await setImmediate();
      expect(broker.receivedBytes()).toBe(0);
    } finally {
      await broker.close();
    }
  });

  test('fails the handshake when minVersion is above the server maxVersion', async () => {
    const broker = await startTlsMqttBroker({ key, cert, maxVersion: 'TLSv1.2' });
    try {
      const error: unknown = await createTcpClient({
        host: '127.0.0.1',
        port: broker.port,
        clientId: 'tls-min-version-mismatch',
        tls: { ca: cert, minVersion: 'TLSv1.3' },
      })
        .connect()
        .catch((reason: unknown) => reason);
      expect(error).toBeInstanceOf(Error);
      await setImmediate();
      expect(broker.receivedBytes()).toBe(0);
    } finally {
      await broker.close();
    }
  });

  test('keeps certificate and hostname verification mandatory even when extra native TLS fields are passed', async () => {
    const broker = await startTlsMqttBroker({ key, cert, ALPNProtocols: ['mqtt'] });
    const insecureSettings: tls.ConnectionOptions = {
      ca: cert,
      servername: 'wrong.example',
      ALPNProtocols: ['mqtt'],
      minVersion: 'TLSv1.2',
      maxVersion: 'TLSv1.3',
      rejectUnauthorized: false,
      checkServerIdentity: () => undefined,
    };
    try {
      const error: unknown = await createTcpClient({
        host: '127.0.0.1',
        port: broker.port,
        clientId: 'mandatory-hostname-verification',
        tls: insecureSettings,
      })
        .connect()
        .catch((reason: unknown) => reason);
      expect(error).toBeInstanceOf(Error);
      await setImmediate();
      expect(broker.receivedBytes()).toBe(0);
    } finally {
      await broker.close();
    }
  });
});
