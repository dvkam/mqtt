import { once } from 'node:events';
import { createServer } from 'node:net';
import { expect, test } from 'vitest';
import * as node from '../src/index.js';
import * as workerd from '../src/workerd.js';

const { createTcpClient } = workerd;

test('the Workers entry replaces only createTcpClient', () => {
  const { createTcpClient: ownFactory, ...rest } = workerd;
  const { createTcpClient: nodeFactory, ...expected } = node;
  expect(rest).toEqual(expected);
  expect(ownFactory).not.toBe(nodeFactory);
});

const inherited: unknown = Object.create({ minVersion: 'TLSv1.3' });
class Settings {
  get ca(): string {
    return 'mine';
  }
}
test.each([
  ['ca', { ca: 'mine' }],
  ['cert', { cert: 'mine', key: 'mine' }],
  ['servername', { servername: 'other.example' }],
  ['rejectUnauthorized', { rejectUnauthorized: false }],
  ['minVersion', inherited],
  ['ca', new Settings()],
])('a TLS setting that Workers ignore is an error: %s', (name, tls) => {
  expect(() => {
    Reflect.apply(createTcpClient, undefined, [{ host: 'broker.example', clientId: 'workerd', tls }]);
  }).toThrow(
    expect.objectContaining({
      code: 'ERR_MQTT_INVALID_ARGUMENT',
      message: `Cloudflare Workers do not support the TLS option ${name}. Use tls: {}`,
    }),
  );
});

test.each([null, false, 'yes'])('a value for tls that is not an object is an error: %s', (tls) => {
  expect(() => {
    Reflect.apply(createTcpClient, undefined, [{ host: 'broker.example', clientId: 'workerd', tls }]);
  }).toThrow(expect.objectContaining({ code: 'ERR_MQTT_INVALID_ARGUMENT', message: 'tls must be an object' }));
});

test.each([
  ['TLS', { tls: {} }, 0x16],
  ['CONNECT', {}, 0x10],
])('a connection starts with %s', async (_name, options, first) => {
  const server = createServer();
  try {
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const address = server.address();
    if (address === null || typeof address === 'string') throw new Error('Expected a TCP address');
    const { promise: received, resolve } = Promise.withResolvers<number | undefined>();
    server.once('connection', (socket) => {
      socket.on('error', () => {});
      socket.once('data', (chunk: string | Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
        resolve(Buffer.from(chunk)[0]);
        socket.destroy();
      });
    });
    const attempt = createTcpClient({ host: '127.0.0.1', port: address.port, clientId: 'workerd', ...options }).connect();
    await expect(attempt).rejects.toHaveProperty('code');
    expect(await received).toBe(first);
  } finally {
    server.close();
  }
});
