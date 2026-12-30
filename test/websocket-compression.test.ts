import { once } from 'node:events';
import { createConnection, createServer, type Socket } from 'node:net';
import { generate, parser, type Packet } from 'mqtt-packet';
import { expect, test } from 'vitest';
import { WebSocketServer, type RawData } from 'ws';
import { createWebSocketClient, type WebSocketCompressionOptions } from '../src/ws.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';

interface EchoBroker {
  readonly url: string;
  readonly proxyUrl: string;
  readonly clientToServerBytes: () => number;
  readonly serverToClientBytes: () => number;
  readonly resetCounts: () => void;
  readonly offers: readonly (string | undefined)[];
  readonly responses: readonly (string | undefined)[];
  readonly close: () => Promise<void>;
}

async function startEchoBroker(perMessageDeflate: boolean | Readonly<WebSocketCompressionOptions>): Promise<EchoBroker> {
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0, perMessageDeflate });
  await once(server, 'listening');
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Expected a TCP address');
  const offers: (string | undefined)[] = [];
  const responses: (string | undefined)[] = [];

  server.on('headers', (headers, request) => {
    offers.push(request.headers['sec-websocket-extensions']);
    const header = headers.find((line) => line.toLowerCase().startsWith('sec-websocket-extensions:'));
    responses.push(header?.slice(header.indexOf(':') + 1).trim());
  });

  server.on('connection', (socket) => {
    const codec = { protocolVersion: 5 };
    const decoder = parser(codec);
    const subscribed = new Set<string>();
    const qosTwoHeld = new Map<number, { readonly topic: string; readonly payload: Buffer }>();
    let nextMessageId = 1;

    socket.on('message', (data: ReadonlyDeep<RawData>) => {
      if (Buffer.isBuffer(data)) decoder.parse(data);
    });

    decoder.on('packet', (packet: ReadonlyDeep<Packet>) => {
      if (packet.cmd === 'connect') {
        socket.send(generate({ cmd: 'connack', reasonCode: 0, sessionPresent: false }, codec));
      } else if (packet.cmd === 'subscribe' && packet.messageId !== undefined) {
        const granted: (0 | 1 | 2)[] = [];
        for (const sub of packet.subscriptions) {
          subscribed.add(sub.topic);
          granted.push(sub.qos);
        }
        socket.send(generate({ cmd: 'suback', messageId: packet.messageId, granted }, codec));
      } else if (packet.cmd === 'publish') {
        const payload = Buffer.isBuffer(packet.payload) ? packet.payload : Buffer.from(packet.payload);
        if (packet.qos === 0) {
          if (subscribed.has(packet.topic)) {
            socket.send(generate({ cmd: 'publish', qos: 0, dup: false, retain: false, topic: packet.topic, payload }, codec));
          }
        } else if (packet.qos === 1 && packet.messageId !== undefined) {
          socket.send(generate({ cmd: 'puback', messageId: packet.messageId, reasonCode: 0 }, codec));
          if (subscribed.has(packet.topic)) {
            const messageId = nextMessageId++;
            socket.send(
              generate({ cmd: 'publish', qos: 1, dup: false, retain: false, messageId, topic: packet.topic, payload }, codec),
            );
          }
        } else if (packet.qos === 2 && packet.messageId !== undefined) {
          qosTwoHeld.set(packet.messageId, { topic: packet.topic, payload });
          socket.send(generate({ cmd: 'pubrec', messageId: packet.messageId, reasonCode: 0 }, codec));
        }
      } else if (packet.cmd === 'pubrel' && packet.messageId !== undefined) {
        const held = qosTwoHeld.get(packet.messageId);
        qosTwoHeld.delete(packet.messageId);
        socket.send(generate({ cmd: 'pubcomp', messageId: packet.messageId, reasonCode: 0 }, codec));
        if (held !== undefined && subscribed.has(held.topic)) {
          const messageId = nextMessageId++;
          socket.send(
            generate(
              { cmd: 'publish', qos: 2, dup: false, retain: false, messageId, topic: held.topic, payload: held.payload },
              codec,
            ),
          );
        }
      } else if (packet.cmd === 'pubrec' && packet.messageId !== undefined) {
        socket.send(generate({ cmd: 'pubrel', messageId: packet.messageId, reasonCode: 0 }, codec));
      } else if (packet.cmd === 'pingreq') {
        socket.send(generate({ cmd: 'pingresp' }, codec));
      } else if (packet.cmd === 'disconnect') {
        socket.close(1000);
      }
    });
  });

  let clientToServer = 0;
  let serverToClient = 0;
  const proxySockets = new Set<Socket>();
  const proxy = createServer((clientSocket) => {
    clientSocket.setNoDelay(true);
    const upstream = createConnection({ host: '127.0.0.1', port: address.port });
    upstream.setNoDelay(true);
    proxySockets.add(clientSocket);
    proxySockets.add(upstream);
    clientSocket.on('data', (chunk) => {
      clientToServer += chunk.length;
      upstream.write(chunk);
    });
    upstream.on('data', (chunk) => {
      serverToClient += chunk.length;
      clientSocket.write(chunk);
    });
    const cleanup = () => {
      clientSocket.destroy();
      upstream.destroy();
      proxySockets.delete(clientSocket);
      proxySockets.delete(upstream);
    };
    clientSocket.once('close', cleanup);
    clientSocket.once('error', cleanup);
    upstream.once('close', cleanup);
    upstream.once('error', cleanup);
  });
  proxy.listen(0, '127.0.0.1');
  await once(proxy, 'listening');
  const proxyAddress = proxy.address();
  if (proxyAddress === null || typeof proxyAddress === 'string') throw new Error('Expected a proxy TCP address');

  return {
    url: 'ws://127.0.0.1:' + String(address.port),
    proxyUrl: 'ws://127.0.0.1:' + String(proxyAddress.port),
    clientToServerBytes: () => clientToServer,
    serverToClientBytes: () => serverToClient,
    resetCounts() {
      clientToServer = 0;
      serverToClient = 0;
    },
    offers,
    responses,
    async close() {
      for (const socket of proxySockets) socket.destroy();
      for (const socket of server.clients) socket.terminate();
      await Promise.all([
        new Promise<void>((resolve) => {
          proxy.close(() => {
            resolve();
          });
        }),
        new Promise<void>((resolve) => {
          server.close(() => {
            resolve();
          });
        }),
      ]);
    },
  };
}

test('negotiates perMessageDeflate with bounded window bits and cuts TCP wire bytes', async () => {
  const broker = await startEchoBroker({ threshold: 64 });
  try {
    const topic = 'factory/plant-04/line-12/station-09/sensor/temp-01';
    const sendTelemetry = async (perMessageDeflate: boolean | Readonly<WebSocketCompressionOptions>) => {
      const received: string[] = [];
      const client = await createWebSocketClient({
        url: broker.proxyUrl,
        clientId: perMessageDeflate === false ? 'plain-client' : 'compressed-client',
        perMessageDeflate,
        onMessage(message) {
          received.push(message.payload.toString('utf8'));
        },
      }).connect();
      await client.subscribe(topic, { qos: 0 });
      await client.ping();
      broker.resetCounts();
      const count = 64;
      for (let index = 0; index < count; index++) {
        const payload = JSON.stringify({
          device: 'sensor-node-0042',
          temperatureC: 22.4 + (index % 5) * 0.1,
          humidityPct: 48.2,
          status: 'nominal',
          sequence: index,
        });
        await client.publish(topic, payload, { qos: 0 });
      }
      await client.ping();
      await viWaitForLength(received, count);
      const sent = broker.clientToServerBytes();
      const back = broker.serverToClientBytes();
      await client.disconnect();
      return { sent, back, received };
    };

    const plain = await sendTelemetry(false);
    const compressed = await sendTelemetry(true);

    expect(broker.offers[0]).toBeUndefined();
    expect(broker.offers[1]).toContain('permessage-deflate');
    expect(broker.offers[1]).toContain('client_max_window_bits=12');
    expect(broker.offers[1]).toContain('server_max_window_bits=12');
    expect(broker.responses[1]).toContain('permessage-deflate');
    expect(compressed.received).toEqual(plain.received);
    expect(compressed.sent).toBeLessThan(plain.sent * 0.4);
    expect(compressed.back).toBeLessThan(plain.back * 0.4);
  } finally {
    await broker.close();
  }
});

test('falls back cleanly to uncompressed when the server disables perMessageDeflate', async () => {
  const broker = await startEchoBroker(false);
  try {
    const received: { readonly topic: string; readonly payload: string; readonly qos: 0 | 1 | 2 }[] = [];
    const client = await createWebSocketClient({
      url: broker.url,
      clientId: 'fallback-client',
      perMessageDeflate: true,
      onMessage(message) {
        received.push({ topic: message.topic, payload: message.payload.toString('utf8'), qos: message.qos });
      },
    }).connect();
    expect(broker.offers[0]).toContain('permessage-deflate');
    expect(broker.responses[0]).toBeUndefined();

    await client.subscribe('fallback/topic', { qos: 2 });
    await client.publish('fallback/topic', 'qos0-payload', { qos: 0 });
    await client.publish('fallback/topic', 'qos1-payload', { qos: 1 });
    await client.publish('fallback/topic', 'qos2-payload', { qos: 2 });
    await viWaitForLength(received, 3);
    expect(received).toEqual([
      { topic: 'fallback/topic', payload: 'qos0-payload', qos: 0 },
      { topic: 'fallback/topic', payload: 'qos1-payload', qos: 1 },
      { topic: 'fallback/topic', payload: 'qos2-payload', qos: 2 },
    ]);
    await client.disconnect();
  } finally {
    await broker.close();
  }
});

test('accepts a server that enforces client_no_context_takeover', async () => {
  const broker = await startEchoBroker({ clientNoContextTakeover: true });
  try {
    for (const option of [true, { clientNoContextTakeover: false }] as const) {
      const received: string[] = [];
      const client = await createWebSocketClient({
        url: broker.url,
        clientId: 'server-no-ctx',
        perMessageDeflate: option,
        onMessage(message) {
          received.push(message.payload.toString('utf8'));
        },
      }).connect();
      await client.subscribe('ctx/test', { qos: 1 });
      await client.publish('ctx/test', 'repeated payload '.repeat(10), { qos: 1 });
      await viWaitForLength(received, 1);
      expect(received[0]).toBe('repeated payload '.repeat(10));
      await client.disconnect();
    }
    expect(broker.responses[0]).toContain('client_no_context_takeover');
    expect(broker.responses[1]).toContain('client_no_context_takeover');
  } finally {
    await broker.close();
  }
});

test('enforces threshold even when context takeover is enabled', async () => {
  const broker = await startEchoBroker({ threshold: 0 });
  try {
    const measurePings = async (perMessageDeflate: boolean | Readonly<WebSocketCompressionOptions>) => {
      const client = await createWebSocketClient({
        url: broker.proxyUrl,
        clientId: 'threshold-ping',
        perMessageDeflate,
      }).connect();
      await client.ping();
      broker.resetCounts();
      for (let index = 0; index < 20; index++) await client.ping();
      const sent = broker.clientToServerBytes();
      await client.disconnect();
      return sent;
    };

    const plainBytes = await measurePings(false);
    const defaultThresholdBytes = await measurePings(true);
    const zeroThresholdBytes = await measurePings({ threshold: 0 });

    // A 2-byte PINGREQ plus a 6-byte masked header is 8 bytes on the wire.
    expect(plainBytes).toBe(20 * 8);
    expect(defaultThresholdBytes).toBe(plainBytes);
    // Compressing 2-byte PINGREQ frames expands them on the wire.
    expect(zeroThresholdBytes).toBeGreaterThan(plainBytes);
  } finally {
    await broker.close();
  }
});

test('preserves integrity across bursts and QoS 0, 1 and 2 with custom compression options', async () => {
  const broker = await startEchoBroker({ threshold: 64 });
  try {
    const configs: readonly (boolean | Readonly<WebSocketCompressionOptions>)[] = [
      true,
      {
        threshold: 32,
        clientNoContextTakeover: true,
        serverNoContextTakeover: true,
        clientMaxWindowBits: 8,
        serverMaxWindowBits: 8,
        concurrencyLimit: 4,
      },
      {
        threshold: 128,
        clientMaxWindowBits: 15,
        serverMaxWindowBits: 15,
      },
    ];
    for (const [caseIndex, config] of configs.entries()) {
      const topic = `burst/case-${String(caseIndex)}/sensor/reading`;
      const received: { readonly qos: 0 | 1 | 2; readonly payload: string }[] = [];
      const mutableOptions: WebSocketCompressionOptions | boolean = typeof config === 'boolean' ? config : { ...config };
      const opening = createWebSocketClient({
        url: broker.url,
        clientId: 'burst-' + String(caseIndex),
        perMessageDeflate: mutableOptions,
        onMessage(message) {
          received.push({ qos: message.qos, payload: message.payload.toString('utf8') });
        },
      }).connect();
      if (typeof mutableOptions !== 'boolean') {
        mutableOptions.threshold = 999_999;
        mutableOptions.clientMaxWindowBits = 99;
      }
      const client = await opening;
      await client.subscribe(topic, { qos: 2 });

      const expected: { readonly qos: 0 | 1 | 2; readonly payload: string }[] = [];
      const burstWrites: Promise<unknown>[] = [];
      for (let index = 0; index < 32; index++) {
        const qos: 0 | 1 | 2 = index % 3 === 0 ? 0 : index % 3 === 1 ? 1 : 2;
        const payload = JSON.stringify({
          caseIndex,
          index,
          qos,
          data: 'telemetry-field-value-repeated-for-compression-' + String(index % 4),
        });
        expected.push({ qos, payload });
        burstWrites.push(client.publish(topic, payload, { qos }));
      }
      await Promise.all(burstWrites);
      await viWaitForLength(received, expected.length);
      expect(received).toHaveLength(expected.length);
      for (const entry of expected) {
        expect(received).toContainEqual(entry);
      }
      await client.disconnect();
    }
  } finally {
    await broker.close();
  }
});

test('enforces maxWebSocketMessageBytes on compressed inbound zip-bomb payloads', async () => {
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0, perMessageDeflate: { threshold: 0 } });
  await once(server, 'listening');
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Expected a TCP address');

  let compressedWireBytes = 0;
  const proxySockets = new Set<Socket>();
  const proxy = createServer((clientSocket) => {
    const upstream = createConnection({ host: '127.0.0.1', port: address.port });
    proxySockets.add(clientSocket);
    proxySockets.add(upstream);
    clientSocket.on('data', (chunk) => {
      upstream.write(chunk);
    });
    upstream.on('data', (chunk) => {
      compressedWireBytes += chunk.length;
      clientSocket.write(chunk);
    });
    const cleanup = () => {
      clientSocket.destroy();
      upstream.destroy();
    };
    clientSocket.once('close', cleanup);
    upstream.once('close', cleanup);
  });
  proxy.listen(0, '127.0.0.1');
  await once(proxy, 'listening');
  const proxyAddress = proxy.address();
  if (proxyAddress === null || typeof proxyAddress === 'string') throw new Error('Expected a proxy TCP address');

  server.on('connection', (socket) => {
    const codec = { protocolVersion: 5 };
    const decoder = parser(codec);
    socket.on('message', (data: ReadonlyDeep<RawData>) => {
      if (Buffer.isBuffer(data)) decoder.parse(data);
    });
    decoder.on('packet', (packet: ReadonlyDeep<Packet>) => {
      if (packet.cmd === 'connect') {
        socket.send(generate({ cmd: 'connack', reasonCode: 0, sessionPresent: false }, codec));
      } else if (packet.cmd === 'pingreq') {
        // 128 KiB of zeroes compresses to a few hundred bytes on the wire, far under 1024,
        // but inflates to 128 KiB, exceeding maxWebSocketMessageBytes (1024).
        compressedWireBytes = 0;
        socket.send(Buffer.alloc(128 * 1024, 0));
      }
    });
  });

  try {
    const client = await createWebSocketClient({
      url: 'ws://127.0.0.1:' + String(proxyAddress.port),
      clientId: 'zip-bomb-guard',
      perMessageDeflate: true,
      maxPacketBytes: 512,
      maxWebSocketMessageBytes: 1024,
      timeoutMs: 500,
    }).connect();

    const failure = await client.ping().catch((reason: unknown) => reason);
    expect(failure).toMatchObject({
      code: 'ERR_MQTT_RECEIVE_LIMIT',
      message: 'WebSocket receive message limit exceeded',
      cause: { code: 'WS_ERR_UNSUPPORTED_MESSAGE_LENGTH' },
    });
    // Confirm the wire payload was indeed smaller than the uncompressed limit.
    expect(compressedWireBytes).toBeGreaterThan(0);
    expect(compressedWireBytes).toBeLessThan(1024);
    await expect(client.publish('after', 'fail')).rejects.toBe(failure);
  } finally {
    for (const socket of proxySockets) socket.destroy();
    for (const socket of server.clients) socket.terminate();
    await Promise.all([
      new Promise<void>((resolve) => {
        proxy.close(() => {
          resolve();
        });
      }),
      new Promise<void>((resolve) => {
        server.close(() => {
          resolve();
        });
      }),
    ]);
  }
});

test('write budget still rejects an oversized publish when perMessageDeflate is active', async () => {
  const broker = await startEchoBroker(true);
  try {
    const client = await createWebSocketClient({
      url: broker.url,
      clientId: 'compressed-budget',
      perMessageDeflate: true,
      maxBufferedBytes: 128,
    }).connect();
    await expect(client.publish('budget', 'x'.repeat(256))).rejects.toThrow('WebSocket write budget exceeded');
    await client.ping();
    await client.disconnect();
  } finally {
    await broker.close();
  }
});

const invalidCompressionValues: readonly (readonly [string, unknown])[] = [
  ['null', null],
  ['number', 1],
  ['string', 'true'],
  ['array', []],
  ['Uint8Array', new Uint8Array(1)],
  ['Date', new Date()],
  ['RegExp', /deflate/u],
  ['unknown property', { zlibDeflateOptions: { level: 1 } }],
  ['negative threshold', { threshold: -1 }],
  ['fractional threshold', { threshold: 12.5 }],
  ['NaN threshold', { threshold: Number.NaN }],
  ['Infinity threshold', { threshold: Number.POSITIVE_INFINITY }],
  ['string threshold', { threshold: '64' }],
  ['non-boolean clientNoContextTakeover', { clientNoContextTakeover: 1 }],
  ['non-boolean serverNoContextTakeover', { serverNoContextTakeover: 'true' }],
  ['clientMaxWindowBits below 8', { clientMaxWindowBits: 7 }],
  ['clientMaxWindowBits above 15', { clientMaxWindowBits: 16 }],
  ['fractional clientMaxWindowBits', { clientMaxWindowBits: 12.5 }],
  ['boolean clientMaxWindowBits', { clientMaxWindowBits: true }],
  ['serverMaxWindowBits below 8', { serverMaxWindowBits: 7 }],
  ['serverMaxWindowBits above 15', { serverMaxWindowBits: 16 }],
  ['NaN serverMaxWindowBits', { serverMaxWindowBits: Number.NaN }],
  ['zero concurrencyLimit', { concurrencyLimit: 0 }],
  ['negative concurrencyLimit', { concurrencyLimit: -2 }],
  ['fractional concurrencyLimit', { concurrencyLimit: 2.5 }],
  ['string concurrencyLimit', { concurrencyLimit: '10' }],
];

test.each(invalidCompressionValues)('rejects invalid perMessageDeflate (%s) with ERR_MQTT_INVALID_ARGUMENT', async (_, value) => {
  const options: Record<string, unknown> = {
    url: 'ws://127.0.0.1:1',
    clientId: 'invalid-deflate',
    perMessageDeflate: value,
  };
  await expect(
    createWebSocketClient({
      url: 'ws://127.0.0.1:1',
      clientId: 'invalid-deflate',
      ...options,
    }).connect(),
  ).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
});

async function viWaitForLength(items: readonly unknown[], expected: number): Promise<void> {
  const deadline = performance.now() + 5000;
  while (items.length < expected && performance.now() < deadline) {
    await new Promise<void>((resolve) => {
      setTimeout(resolve, 10);
    });
  }
  expect(items.length).toBe(expected);
}
