import { createServer as createHttpsServer } from 'node:https';
import tls from 'node:tls';
import { describe, expect, test, vi } from 'vitest';
import { WebSocketServer } from 'ws';
import { encodePacket } from '../src/codec.js';
import { createTcpClient, type TcpTlsOptions } from '../src/index.js';
import { createWebSocketClient } from '../src/ws.js';
import { authority, client, server as identity } from './experiments/tls-identities.js';

const { pfx, passphrase } = client;
const bundle = { pfx, passphrase };

/** Client settings that both adapters accept, by the name a test uses for them. */
const settings = {
  'a PKCS#12 bundle': bundle,
  'an encrypted key': { cert: client.cert, key: client.key, passphrase },
  'a secure context': { secureContext: tls.createSecureContext({ ca: authority, ...bundle }) },
  'another authority': { ca: client.cert },
  'a wrong passphrase': { pfx, passphrase: 'wrong' },
  'an invalid revocation list': { crl: 'not a list' },
  'at least TLS 1.3': { minVersion: 'TLSv1.3' },
  'at most TLS 1.2': { maxVersion: 'TLSv1.2' },
  'one cipher': { ciphers: 'ECDHE-ECDSA-AES256-GCM-SHA384', maxVersion: 'TLSv1.2' },
  'only RSA signatures': { sigalgs: 'RSA-PSS+SHA256' },
  'only P-384': { ecdhCurve: 'P-384' },
} satisfies Record<string, Omit<TcpTlsOptions, 'ALPNProtocols' | 'servername'>>;

const tcpSettings = {
  ...settings,
  'two ALPN protocols': { ALPNProtocols: ['x-other', 'mqtt'] },
  'an unknown ALPN protocol': { ALPNProtocols: ['x-other'] },
} satisfies Record<string, TcpTlsOptions>;

type BrokerOptions = Readonly<{
  requestCert?: boolean;
  maxVersion?: 'TLSv1.2';
  ciphers?: string;
  ecdhCurve?: string;
  ALPNProtocols?: readonly string[];
}>;

const connack = encodePacket({ cmd: 'connack', sessionPresent: false, reasonCode: 0 });

type Peer = Readonly<Pick<tls.TLSSocket, 'getProtocol' | 'alpnProtocol' | 'getPeerCertificate'>>;

/** What a broker learned from the handshake. */
function describeHandshake(socket: Peer) {
  return {
    protocol: socket.getProtocol(),
    alpn: socket.alpnProtocol,
    subject: socket.getPeerCertificate().subject,
  };
}

/** The address of a started broker, which accepts every CONNECT and sends nothing else. */
async function listen(server: Readonly<Pick<tls.Server, 'listen' | 'address'>>): Promise<number> {
  await new Promise<void>((resolve) => {
    server.listen(0, '127.0.0.1', resolve);
  });
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Expected a TCP address');
  return address.port;
}

async function tcpBroker(options: BrokerOptions = {}) {
  const handshakes: ReturnType<typeof describeHandshake>[] = [];
  const server = tls.createServer({ ...identity, ca: authority, ...options });
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The handler calls `write` on `socket`, which is how this scripted peer answers the client under test. The rule accepts only a read-only type, and that would be false for this parameter.
  server.on('secureConnection', (socket) => {
    handshakes.push(describeHandshake(socket));
    socket.on('error', () => {});
    socket.once('data', () => {
      socket.write(connack);
    });
  });
  const port = await listen(server);
  return {
    port,
    handshakes,
    connect: async (name: keyof typeof tcpSettings) =>
      createTcpClient({
        host: '127.0.0.1',
        port,
        clientId: 'tls-options',
        tls: { ca: authority, servername: 'localhost', ...tcpSettings[name] },
      }).connect(),
    [Symbol.dispose]() {
      server.close();
    },
  };
}

/** The same broker over WSS. */
async function webSocketBroker(options: BrokerOptions = {}) {
  const handshakes: ReturnType<typeof describeHandshake>[] = [];
  const server = createHttpsServer({ ...identity, ca: authority, ...options });
  server.on('secureConnection', (socket: Peer) => {
    handshakes.push(describeHandshake(socket));
  });
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The handler calls `send` on `socket`, which is how this scripted peer answers the client under test. The rule accepts only a read-only type, and that would be false for this parameter.
  new WebSocketServer({ server }).on('connection', (socket) => {
    socket.once('message', () => {
      socket.send(connack);
    });
  });
  const port = await listen(server);
  return {
    port,
    handshakes,
    connect: async (name: keyof typeof settings) =>
      createWebSocketClient({
        url: 'wss://localhost:' + port,
        clientId: 'tls-options',
        tls: { ca: authority, ...settings[name] },
      }).connect(),
    [Symbol.dispose]() {
      server.close();
    },
  };
}

test('connects with an ALPN protocol to a broker that requires one', async () => {
  using broker = await tcpBroker({ ALPNProtocols: ['mqtt'] });
  const session = await broker.connect('two ALPN protocols');
  expect(broker.handshakes).toMatchObject([{ alpn: 'mqtt' }]);
  await session.disconnect();
});

test('reports the TLS error of a broker that refuses the ALPN protocols', async () => {
  using broker = await tcpBroker({ ALPNProtocols: ['mqtt'] });
  await expect(broker.connect('an unknown ALPN protocol')).rejects.toThrow('alert no application protocol');
});

test('fails when the broker ignores the ALPN protocols', async () => {
  using broker = await tcpBroker();
  await expect(broker.connect('two ALPN protocols')).rejects.toMatchObject({
    code: 'ERR_MQTT_TRANSPORT',
    message: 'TLS server selected none of the ALPN protocols',
  });
});

test('checks the ALPN protocols it offered when the caller clears the options during the handshake', async () => {
  using broker = await tcpBroker();
  const tlsOptions: TcpTlsOptions = { ca: authority, servername: 'localhost', ALPNProtocols: ['mqtt'] };
  const connecting = createTcpClient({ host: '127.0.0.1', port: broker.port, clientId: 'tls-options', tls: tlsOptions }).connect();
  tlsOptions.ALPNProtocols = undefined;
  await expect(connecting).rejects.toThrow('TLS server selected none of the ALPN protocols');
});

test('keeps the ALPN refusal when the caller cancels before the socket reports it', async () => {
  using broker = await tcpBroker();
  const controller = new AbortController();
  const connections = vi.spyOn(tls, 'connect');
  try {
    const connecting = createTcpClient({
      host: '127.0.0.1',
      port: broker.port,
      clientId: 'tls-options',
      signal: controller.signal,
      tls: { ca: authority, servername: 'localhost', ALPNProtocols: ['mqtt'] },
    }).connect();
    const result = connections.mock.results[0];
    if (result?.type !== 'return') throw new Error('Expected a TLS socket');
    result.value.once('secureConnect', () => {
      controller.abort(new Error('canceled later'));
    });
    await expect(connecting).rejects.toThrow('TLS server selected none of the ALPN protocols');
  } finally {
    connections.mockRestore();
  }
});

describe.each([
  ['TCP', tcpBroker],
  ['WebSocket', webSocketBroker],
] as const)('%s', (_kind, startBroker) => {
  test.each(['a PKCS#12 bundle', 'an encrypted key', 'a secure context'] as const)(
    'authenticates the client with %s',
    async (name) => {
      using broker = await startBroker({ requestCert: true });
      const session = await broker.connect(name);
      expect(broker.handshakes).toMatchObject([{ subject: { CN: 'MQTT test client' } }]);
      await session.disconnect();
    },
  );

  test('verifies the certificate when the process turns verification off', async () => {
    vi.stubEnv('NODE_TLS_REJECT_UNAUTHORIZED', '0');
    try {
      using broker = await startBroker();
      await expect(broker.connect('another authority')).rejects.toMatchObject({ code: 'SELF_SIGNED_CERT_IN_CHAIN' });
    } finally {
      vi.unstubAllEnvs();
    }
  });

  test('negotiates no version above maxVersion', async () => {
    using broker = await startBroker();
    const session = await broker.connect('at most TLS 1.2');
    expect(broker.handshakes).toMatchObject([{ protocol: 'TLSv1.2' }]);
    await session.disconnect();
  });

  test.each([
    ['a wrong passphrase', {}, 'mac verify failure'],
    ['an invalid revocation list', {}, 'Failed to parse CRL'],
    ['at least TLS 1.3', { maxVersion: 'TLSv1.2' }, 'alert protocol version'],
    ['one cipher', { ciphers: 'ECDHE-ECDSA-AES128-GCM-SHA256' }, 'alert handshake failure'],
    ['only RSA signatures', {}, 'alert handshake failure'],
    ['only P-384', { ecdhCurve: 'P-256' }, 'alert handshake failure'],
  ] as const)('reports the TLS error for %s', async (name, brokerOptions, message) => {
    using broker = await startBroker(brokerOptions);
    await expect(broker.connect(name)).rejects.toThrow(message);
  });
});

test.each([
  'ca',
  'cert',
  'key',
  'pfx',
  'passphrase',
  'crl',
  'minVersion',
  'maxVersion',
  'ciphers',
  'sigalgs',
  'ecdhCurve',
  'secureContext',
  'servername',
  'ALPNProtocols',
])('rejects a top-level WebSocket %s before opening a socket', async (key) => {
  const options = { url: 'wss://127.0.0.1:1', clientId: 'old-options', [key]: undefined };
  await expect(createWebSocketClient(options).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'Move WebSocket option ' + key + ' into tls',
  });
});

test('rejects a TLS configuration on a plaintext WebSocket', async () => {
  await expect(createWebSocketClient({ url: 'ws://127.0.0.1:1', clientId: 'plain', tls: {} }).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'WebSocket tls requires a secure URL',
  });
});

async function openWithAlpn(port: number) {
  return createWebSocketClient({
    url: 'wss://127.0.0.1:' + port,
    clientId: 'ws-alpn',
    tls: { ca: authority, servername: 'localhost', ALPNProtocols: ['http/1.1', 'h2'] },
  }).connect();
}

test('opens a WebSocket when the server selects HTTP/1.1', async () => {
  using broker = await webSocketBroker({ ALPNProtocols: ['http/1.1'] });
  const session = await openWithAlpn(broker.port);
  expect(broker.handshakes).toMatchObject([{ alpn: 'http/1.1' }]);
  await session.disconnect();
});

test.each(['h2', false] as const)('rejects a WebSocket upgrade when ALPN selects %s', async (protocol) => {
  using broker = await webSocketBroker({ ALPNProtocols: protocol === false ? [] : [protocol] });
  await expect(openWithAlpn(broker.port)).rejects.toMatchObject({
    code: 'ERR_MQTT_TRANSPORT',
    message: 'WebSocket ALPN requires HTTP/1.1',
  });
});
