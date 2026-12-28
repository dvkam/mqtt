import { once } from 'node:events';
import { createServer as createHttpsServer } from 'node:https';
import tls from 'node:tls';
import { describe, expect, test } from 'vitest';
import { WebSocketServer } from 'ws';
import { encodePacket } from '../src/codec.js';
import { createTcpClient } from '../src/index.js';
import { createWebSocketClient } from '../src/ws.js';
import { addresses, authority, server as named } from './experiments/tls-identities.js';

const connack = encodePacket({ cmd: 'connack', sessionPresent: false, reasonCode: 0 });

/** The certificate of a broker by what it names, and the authority that signed it. */
const certificates = {
  localhost: { identity: named, ca: authority },
  addresses: { identity: addresses, ca: addresses.cert },
};
type Certificate = keyof typeof certificates;

/** What a broker sees of a connection. Without SNI, Node reports `false` as the server name. */
interface Arrival {
  readonly address: string | undefined;
  readonly serverName: unknown;
}

function describeArrival(socket: Readonly<Pick<tls.TLSSocket, 'remoteAddress'>>): Arrival {
  return { address: socket.remoteAddress, serverName: 'servername' in socket ? socket.servername : undefined };
}

function portOf(server: Readonly<Pick<tls.Server, 'address'>>): number {
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Expected a TCP address');
  return address.port;
}

/** A broker on one loopback address that accepts every CONNECT. */
async function tcpBroker(certificate: Certificate, address: string) {
  const arrivals: Arrival[] = [];
  const { identity, ca } = certificates[certificate];
  const server = tls.createServer(identity);
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The handler calls `write` on `socket`, which is how this scripted peer answers the client under test. The rule accepts only a read-only type, and that would be false for this parameter.
  server.on('secureConnection', (socket) => {
    arrivals.push(describeArrival(socket));
    socket.on('error', () => {});
    socket.once('data', () => {
      socket.write(connack);
    });
  });
  server.listen(0, address);
  await once(server, 'listening');
  const port = portOf(server);
  return {
    arrivals,
    connect: async (host: string, servername?: string) =>
      createTcpClient({ host, port, clientId: 'tls-server-name', tls: { ca, servername } }).connect(),
    [Symbol.dispose]() {
      server.close();
    },
  };
}

/** The same broker over WSS. */
async function webSocketBroker(certificate: Certificate, address: string) {
  const arrivals: Arrival[] = [];
  const { identity, ca } = certificates[certificate];
  const server = createHttpsServer(identity);
  server.on('secureConnection', (socket: Readonly<Pick<tls.TLSSocket, 'remoteAddress'>>) => {
    arrivals.push(describeArrival(socket));
  });
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The handler calls `send` on `socket`, which is how this scripted peer answers the client under test. The rule accepts only a read-only type, and that would be false for this parameter.
  new WebSocketServer({ server }).on('connection', (socket) => {
    socket.once('message', () => {
      socket.send(connack);
    });
  });
  server.listen(0, address);
  await once(server, 'listening');
  const port = portOf(server);
  return {
    arrivals,
    connect: async (host: string, servername?: string) =>
      createWebSocketClient({
        url: `wss://${host.includes(':') ? `[${host}]` : host}:${port}`,
        clientId: 'tls-server-name',
        tls: { ca, servername },
      }).connect(),
    [Symbol.dispose]() {
      server.close();
    },
  };
}

describe.each([
  ['TCP', tcpBroker],
  ['WebSocket', webSocketBroker],
] as const)('%s', (_kind, startBroker) => {
  test('sends a DNS name as the server name', async () => {
    using broker = await startBroker('localhost', '127.0.0.1');
    const session = await broker.connect('localhost');
    expect(broker.arrivals).toEqual([{ address: '127.0.0.1', serverName: 'localhost' }]);
    await session.disconnect();
  });

  test.each(['127.0.0.1', '::1'])('verifies %s against the certificate and sends no server name', async (address) => {
    using broker = await startBroker('addresses', address);
    const session = await broker.connect(address);
    expect(broker.arrivals).toEqual([{ address, serverName: false }]);
    await session.disconnect();
  });

  test.each(['127.0.0.1', '::1'])('rejects a certificate that does not name %s', async (address) => {
    using broker = await startBroker('localhost', address);
    await expect(broker.connect(address)).rejects.toMatchObject({ code: 'ERR_TLS_CERT_ALTNAME_INVALID' });
  });

  test('sends and verifies the server name that the application gives for an address', async () => {
    using broker = await startBroker('localhost', '::1');
    const session = await broker.connect('::1', 'localhost');
    expect(broker.arrivals).toEqual([{ address: '::1', serverName: 'localhost' }]);
    await session.disconnect();
  });
});
