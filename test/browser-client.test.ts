import { once } from 'node:events';
import { generate, parser, type Packet } from 'mqtt-packet';
import { WebSocketServer, type RawData } from 'ws';
import { afterEach, expect, test, vi } from 'vitest';
import { createBrowserClient } from '../src/browserClient.js';
import * as portable from '../src/portable.js';
import type { SessionEnd } from '../src/session.js';
import type { PacketTransport, PortableOptions } from '../src/portable.js';
import type { ReadonlyBytes, ReadonlyDeep } from '../src/util/bytes.js';

afterEach(() => {
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
  vi.clearAllTimers();
  vi.useRealTimers();
});

async function peer(
  reasonCode = 0,
  dropPing = false,
  properties?: Readonly<{ receiveMaximum?: number; maximumQoS?: number }>,
  unsubscribeReply?: readonly number[],
  connectReplies?: readonly (readonly number[])[],
) {
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0 });
  await once(server, 'listening');
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Expected TCP address');
  const packets: Packet[] = [];
  let closed = false;
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. This code calls `send` on `socket`, which is how it answers or ends the connection it scripts. The rule accepts only a read-only type, and that would be false for this parameter.
  server.on('connection', (socket) => {
    socket.once('close', () => {
      closed = true;
    });
    const decoder = parser({ protocolVersion: 5 });
    socket.on('message', (bytes: ReadonlyDeep<RawData>) => {
      if (Buffer.isBuffer(bytes)) decoder.parse(bytes);
    });
    // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The handler stores `packet` and spreads a PUBLISH into the echo it passes to `send`, which hands it to `generate` of mqtt-packet. `generate` declares the writable `Packet`, and `ReadonlyDeep<Packet>` is not assignable to it (TS2345), so the peer would have to copy every packet.
    decoder.on('packet', (packet) => {
      packets.push(packet);
      // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `value` is handed to `generate` of mqtt-packet, which declares the writable `Packet`. `ReadonlyDeep<Packet>` is not assignable to it (TS2345), so the fixture would have to copy the packet first.
      const send = (value: Packet) => {
        socket.send(generate(value, { protocolVersion: 5 }));
      };
      if (packet.cmd === 'connect' && connectReplies) {
        for (const reply of connectReplies) socket.send(Buffer.from(reply));
      } else if (packet.cmd === 'connect')
        send({
          cmd: 'connack',
          sessionPresent: false,
          reasonCode,
          properties,
        });
      if (packet.cmd === 'subscribe') send({ cmd: 'suback', messageId: packet.messageId, granted: [0] });
      if (packet.cmd === 'unsubscribe') {
        if (unsubscribeReply) socket.send(Buffer.from(unsubscribeReply));
        else send({ cmd: 'unsuback', messageId: packet.messageId, granted: [17] });
      }
      if (packet.cmd === 'publish') send({ ...packet, payload: Buffer.from([0, 255, 128]) });
      if (packet.cmd === 'pingreq' && !dropPing) send({ cmd: 'pingresp' });
    });
  });
  return {
    url: 'ws://127.0.0.1:' + address.port,
    packets,
    get closed() {
      return closed;
    },
    sendWire(bytes: readonly number[]) {
      for (const socket of server.clients) socket.send(Buffer.from(bytes));
    },
    async disconnect() {
      const closed: Promise<unknown[]>[] = [];
      for (const socket of server.clients) {
        closed.push(once(socket, 'close'));
        socket.send(Buffer.from([0xe0, 0]));
      }
      await Promise.all(closed);
    },
    async close() {
      for (const socket of server.clients) socket.terminate();
      await new Promise<void>((resolve) => {
        server.close(() => {
          resolve();
        });
      });
    },
  };
}

test('forwards broker limits and PUBACK to the portable session', async () => {
  const broker = await peer(0, false, { receiveMaximum: 1, maximumQoS: 0 });
  const connect = portable.connectPortable;
  const received: unknown[] = [];
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. This function writes to `transport` (Cannot assign to 'listen' because it is a read-only property), and the rule accepts no parameter that is written, so the code would have to copy the value first. `PacketTransport` is declared in `src/portable.ts`.
  vi.spyOn(portable, 'connectPortable').mockImplementation(async (transport, options: ReadonlyDeep<PortableOptions>) => {
    const listen = transport.listen.bind(transport);
    transport.listen = (onPacket, onClose) =>
      // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The fixture hands `packet` to the session's packet listener, which becomes its owner and delivers it to the application, where the fields are writable (`PacketTopicIsWritable` in test/types/mutable-contracts.ts). The rule accepts only a read-only type, and that would be false for this parameter.
      listen((packet) => {
        if (packet.cmd === 'connack' || packet.cmd === 'puback') received.push(packet);
        onPacket(packet);
      }, onClose);
    return connect(transport, options);
  });
  try {
    const client = await createBrowserClient({ url: broker.url, clientId: 'receive-maximum' }).connect();
    broker.sendWire([0x40, 3, 0, 7, 0x97]);
    await client.ping();
    expect(received).toMatchObject([
      { cmd: 'connack', receiveMaximum: 1, maximumQoS: 0 },
      { cmd: 'puback', messageId: 7, reasonCode: 0x97 },
    ]);
    await client.disconnect();
  } finally {
    await broker.close();
  }
});

test('ends the session on a QoS 1 publication without a QoS 1 handler, as on Node', async () => {
  const broker = await peer(0, true);
  const onMessage = vi.fn<(message: unknown) => void>();
  try {
    const client = await createBrowserClient({ url: broker.url, clientId: 'qos-1-inbound', onMessage }).connect();
    // A QoS 1 publication, then a QoS 0 one with payload 'b'.
    broker.sendWire([0x32, 7, 0, 1, 97, 0, 1, 0, 255, 0x30, 5, 0, 1, 97, 0, 98]);
    await expect.poll(() => broker.packets).toContainEqual(expect.objectContaining({ cmd: 'disconnect', reasonCode: 0x9b }));
    await expect(client.ping()).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x9b });
    expect(onMessage).not.toHaveBeenCalled();
    expect(broker.packets).not.toContainEqual(expect.objectContaining({ cmd: 'puback' }));
  } finally {
    await broker.close();
  }
});

test('runs a public browser MQTT session with native codec and binary message payloads', async () => {
  const broker = await peer();
  const onMessage = vi.fn<(packet: unknown) => void>();
  try {
    const factory = createBrowserClient({ url: broker.url, clientId: 'browser', onMessage });
    const opening = factory.connect();
    expect(factory.connect()).toBe(opening);
    const client = await opening;
    await client.subscribe('a');
    await client.publish('a', 'hello');
    await vi.waitFor(() => {
      expect(onMessage).toHaveBeenCalledWith(expect.objectContaining({ topic: 'a', payload: Uint8Array.of(0, 255, 128) }));
    });
    await client.ping();
    await client.disconnect();
    expect(broker.packets.map(({ cmd }: Readonly<{ cmd: string }>) => cmd)).toEqual([
      'connect',
      'subscribe',
      'publish',
      'pingreq',
      'disconnect',
    ]);
  } finally {
    await broker.close();
  }
});

test('routes normal broker DISCONNECT through the shared session', async () => {
  const broker = await peer();
  try {
    const client = await createBrowserClient({ url: broker.url, clientId: 'broker-disconnect' }).connect();
    await broker.disconnect();
    await expect(client.ping()).rejects.toMatchObject({
      message: 'MQTT broker disconnected',
      code: 'ERR_MQTT_BROKER_DISCONNECT',
      reasonCode: 0,
    });
  } finally {
    await broker.close();
  }
});

test('rejects refused browser CONNECT and closes the attempt', async () => {
  const broker = await peer(0x87);
  try {
    await expect(createBrowserClient({ url: broker.url, clientId: 'refused' }).connect()).rejects.toMatchObject({
      code: 'ERR_MQTT_REFUSED',
      reasonCode: 0x87,
    });
    expect(broker.packets.map(({ cmd }: Readonly<{ cmd: string }>) => cmd)).toEqual(['connect']);
  } finally {
    await broker.close();
  }
});

test('keeps the opening timeout when caller options change during the browser handshake', async () => {
  const broker = await peer();
  const options = {
    url: broker.url,
    clientId: 'stable-handshake',
    timeoutMs: 3000,
    maxPendingPublishes: 1,
    maxPendingPublishBytes: 128,
  };
  try {
    const opening = createBrowserClient(options).connect();
    options.timeoutMs = Infinity;
    options.maxPendingPublishes = 0;
    options.maxPendingPublishBytes = 0;
    const client = await opening;
    await client.ping();
    await client.disconnect();
    expect(broker.packets.map(({ cmd }: Readonly<Pick<Packet, 'cmd'>>) => cmd)).toEqual(['connect', 'pingreq', 'disconnect']);
  } finally {
    await broker.close();
  }
});

test('active abort settles a pending browser ping and rejects later writes', async () => {
  const broker = await peer(0, true);
  const controller = new AbortController();
  try {
    const client = await createBrowserClient({ url: broker.url, clientId: 'abort', signal: controller.signal }).connect();
    const pending = client.ping();
    const reason = new Error('cancel browser session');
    const result = (async () => {
      await expect(pending).rejects.toBe(reason);
    })();
    controller.abort(reason);
    await result;
    await expect(client.publish('a', 'late')).rejects.toBe(reason);
  } finally {
    await broker.close();
  }
});

test('rejects cancellation during portable-to-browser connection handoff', async () => {
  const broker = await peer();
  const controller = new AbortController();
  const reason = new Error('cancel final handoff');
  const connect = portable.connectPortable;
  vi.spyOn(portable, 'connectPortable').mockImplementation(
    async (transport: Readonly<PacketTransport>, options: ReadonlyDeep<PortableOptions>) => {
      const client = await connect(transport, options);
      controller.abort(reason);
      return client;
    },
  );
  try {
    await expect(createBrowserClient({ url: broker.url, clientId: 'handoff', signal: controller.signal }).connect()).rejects.toBe(
      reason,
    );
  } finally {
    await broker.close();
  }
});

test('ping timeout retires locally without waiting for a second native-close deadline', async () => {
  class StalledSocket extends EventTarget {
    static OPEN = 1;
    static CLOSING = 2;
    protocol = 'mqtt';
    readyState = 1;
    binaryType = 'arraybuffer';
    bufferedAmount = 0;
    constructor() {
      super();
      queueMicrotask(() => {
        this.dispatchEvent(new Event('open'));
      });
    }
    send(bytes: ReadonlyBytes) {
      if (bytes[0] === 0x10)
        queueMicrotask(() => {
          this.dispatchEvent(new MessageEvent('message', { data: Uint8Array.of(0x20, 3, 0, 0, 0).buffer }));
        });
    }
    close() {
      this.readyState = 2;
    }
  }
  vi.stubGlobal('WebSocket', StalledSocket);
  vi.useFakeTimers();
  const client = await createBrowserClient({ url: 'ws://localhost', clientId: 'deadline', timeoutMs: 50 }).connect();
  let settled = false;
  const result = client.ping().catch((error: unknown) => {
    settled = true;
    return error;
  });
  await vi.advanceTimersByTimeAsync(50);
  expect(settled).toBe(true);
  await expect(result).resolves.toMatchObject({ message: 'MQTT operation timed out', code: 'ERR_MQTT_TIMEOUT', fatal: true });
  await vi.advanceTimersByTimeAsync(50);
});

test('browser publication pressure leaves native admission room for unsubscribe, ping and disconnect', async () => {
  const broker = await peer();
  try {
    const options = { url: broker.url, clientId: 'reserve', maxBufferedBytes: 32, reservedControlBytes: 8 };
    const opening = createBrowserClient(options).connect();
    options.maxBufferedBytes = 1;
    options.reservedControlBytes = 1;
    const client = await opening;
    const queued = vi.spyOn(WebSocket.prototype, 'bufferedAmount', 'get').mockReturnValue(18);
    await client.publish('a', '');
    queued.mockReturnValue(24);
    await expect(client.publish('a', '')).rejects.toThrow('WebSocket write budget exceeded');
    await client.unsubscribe('a');
    await client.ping();
    await client.disconnect();
    expect(broker.packets.map(({ cmd }: Readonly<Pick<Packet, 'cmd'>>) => cmd)).toEqual([
      'connect',
      'publish',
      'unsubscribe',
      'pingreq',
      'disconnect',
    ]);
  } finally {
    await broker.close();
  }
});

test.each(['subscribe', 'unsubscribe'] as const)(
  'rejects unsupported browser shared filters before %s admission',
  async (command) => {
    const broker = await peer();
    try {
      const client = await createBrowserClient({ url: broker.url, clientId: 'shared-filter' }).connect();
      await expect(client[command]('$share/group/a')).rejects.toThrow('Unsupported shared subscription');
      await client.ping();
      await client[command]('a');
      expect(broker.packets[2]).toMatchObject({ cmd: command, messageId: 1 });
      await client.disconnect();
    } finally {
      await broker.close();
    }
  },
);

test.each([
  { bytes: [0xb0, 5, 0, 1, 0, 0, 17, 0xc0, 0], code: 0x82 },
  { bytes: [0xb0, 4, 0, 1, 0, 1], code: 0x82 },
  { bytes: [0xb0, 3, 0, 1, 0], code: 0x81 },
  { bytes: [0xb0, 4, 0, 0, 0, 17], code: 0x82 },
])(
  'reports an invalid UNSUBACK through the browser wire path with $code',
  async ({ bytes, code }: Readonly<{ bytes: readonly number[]; code: number }>) => {
    const broker = await peer(0, false, undefined, [...bytes, 0x30, 4, 0, 1, 97, 0]);
    try {
      const onMessage = vi.fn<() => void>();
      const client = await createBrowserClient({ url: broker.url, clientId: 'unsuback-protocol', onMessage }).connect();
      const failure = await client.unsubscribe('a').catch((reason: unknown) => reason);
      expect(failure).toMatchObject({ reasonCode: code });
      await expect(client.ping()).rejects.toBe(failure);
      await expect.poll(() => broker.packets[2]).toMatchObject({ cmd: 'disconnect', reasonCode: code });
      expect(onMessage).not.toHaveBeenCalled();
    } finally {
      await broker.close();
    }
  },
);

const acceptedConnack = [0x20, 3, 0, 0, 0];
const malformedSuback = [0x90, 3, 0, 1, 0];

test.each([
  { layout: 'one message', replies: [[...acceptedConnack, ...malformedSuback]] },
  { layout: 'a split CONNACK', replies: [acceptedConnack.slice(0, 3), [...acceptedConnack.slice(3), ...malformedSuback]] },
  { layout: 'separate messages', replies: [acceptedConnack, malformedSuback] },
])(
  'reports the malformed acknowledgment after accepting CONNACK with $layout',
  async ({ layout, replies }: Readonly<{ layout: string; replies: readonly (readonly number[])[] }>) => {
    const broker = await peer(0, false, undefined, undefined, replies);
    try {
      const opening = createBrowserClient({ url: broker.url, clientId: 'ack-order' }).connect();
      const opened = await opening.catch((reason: unknown) => ({ reason }));
      expect(layout === 'separate messages' || 'reason' in opened).toBe(true);
      await expect.poll(() => broker.closed).toBe(true);
      const outcome = 'reason' in opened ? opened.reason : await opened.ping().catch((reason: unknown) => reason);
      expect(outcome).toMatchObject({ message: 'Invalid SUBACK', reasonCode: 0x81 });
      expect(broker.packets[1]).toMatchObject({ cmd: 'disconnect', reasonCode: 0x81 });
      expect(broker.packets).toHaveLength(2);
    } finally {
      await broker.close();
    }
  },
);

test('preserves the CONNACK refusal ahead of a malformed acknowledgment', async () => {
  const broker = await peer(0, false, undefined, undefined, [[0x20, 3, 0, 0x87, 0, ...malformedSuback]]);
  try {
    const opening = createBrowserClient({ url: broker.url, clientId: 'refusal-order' }).connect();
    await expect(opening).rejects.toMatchObject({
      message: 'MQTT acknowledgment refused',
      code: 'ERR_MQTT_REFUSED',
      reasonCode: 0x87,
    });
    await expect.poll(() => broker.closed).toBe(true);
    expect(broker.packets).toHaveLength(1);
  } finally {
    await broker.close();
  }
});

const brokerPingreq = [0xc0, 0];
const invalidHeader = [0xff, 0];
// The body alone would fill the default 1 MiB packet limit.
const oversized = [0x30, 0x80, 0x80, 0x40];

test.each([
  {
    order: 'after a split CONNACK and before a malformed ACK',
    replies: [acceptedConnack.slice(0, 3), [...acceptedConnack.slice(3), ...brokerPingreq, ...malformedSuback]],
    code: 0x82,
    message: 'Unexpected MQTT packet from broker: PINGREQ',
    notice: true,
  },
  {
    order: 'after a split CONNACK and before an invalid header',
    replies: [acceptedConnack.slice(0, 3), [...acceptedConnack.slice(3), ...brokerPingreq, ...invalidHeader]],
    code: 0x82,
    message: 'Unexpected MQTT packet from broker: PINGREQ',
    notice: true,
  },
  {
    order: 'before a successful CONNACK',
    replies: [[...brokerPingreq, ...acceptedConnack]],
    code: 0x82,
    message: 'Unexpected MQTT packet from broker: PINGREQ',
    notice: false,
  },
  {
    order: 'after a refused CONNACK',
    replies: [[0x20, 3, 0, 0x87, 0, ...brokerPingreq]],
    code: 0x87,
    message: 'MQTT acknowledgment refused',
    notice: false,
  },
])(
  'honors wire order when PINGREQ appears $order',
  async ({
    replies,
    code,
    message,
    notice,
  }: Readonly<{
    replies: readonly (readonly number[])[];
    code: number;
    message: string;
    notice: boolean;
  }>) => {
    const broker = await peer(0, false, undefined, undefined, replies);
    try {
      const opening = createBrowserClient({ url: broker.url, clientId: 'direction-order' }).connect();
      const refused = message === 'MQTT acknowledgment refused';
      await expect(opening).rejects.toMatchObject(
        refused
          ? { code: 'ERR_MQTT_REFUSED', reasonCode: code, message }
          : { code: 'ERR_MQTT_PROTOCOL', reasonCode: code, message },
      );
      await expect.poll(() => broker.closed).toBe(true);
      expect(broker.packets).toHaveLength(notice ? 2 : 1);
      expect(broker.packets.slice(1)).toMatchObject(notice ? [{ cmd: 'disconnect', reasonCode: code }] : []);
    } finally {
      await broker.close();
    }
  },
);

test('preserves a CONNACK refusal ahead of a generic decoder failure', async () => {
  const broker = await peer(0, false, undefined, undefined, [[0x20, 3, 0, 0x87, 0, ...oversized]]);
  try {
    const opening = createBrowserClient({ url: broker.url, clientId: 'generic-refusal-order' }).connect();
    await expect(opening).rejects.toMatchObject({
      code: 'ERR_MQTT_REFUSED',
      reasonCode: 0x87,
      message: 'MQTT acknowledgment refused',
    });
    await expect.poll(() => broker.closed).toBe(true);
    expect(broker.packets).toHaveLength(1);
  } finally {
    await broker.close();
  }
});

test.each([
  { suffix: malformedSuback, description: 'classified ACK', notice: true, message: 'Invalid SUBACK' },
  {
    suffix: invalidHeader,
    description: 'malformed header',
    notice: true,
    // The framer checks the fixed header on its first byte, as on Node.
    message: 'Invalid header flag bits',
  },
  {
    suffix: oversized,
    description: 'packet over the local limit',
    notice: false,
    message: 'MQTT packet allocation limit exceeded',
  },
])(
  'handles the PUBLISH prefix before a $description',
  async ({ suffix, notice, message }: Readonly<{ suffix: readonly number[]; notice: boolean; message: string }>) => {
    const broker = await peer(0, true);
    try {
      const onMessage = vi.fn<() => void>();
      const client = await createBrowserClient({ url: broker.url, clientId: 'message-order', onMessage }).connect();
      const ping = client.ping();
      broker.sendWire([0x30, 5, 0, 1, 97, 0, 42, ...suffix]);
      await expect(ping).rejects.toThrow(message);
      await expect.poll(() => broker.closed).toBe(true);
      expect(onMessage).toHaveBeenCalledTimes(1);
      expect(broker.packets.slice(2)).toMatchObject(notice ? [{ cmd: 'disconnect', reasonCode: 0x81 }] : []);
    } finally {
      await broker.close();
    }
  },
);

test.each(['abort', 'throw'] as const)('keeps the prefix handler %s ahead of a decoder failure', async (mode) => {
  const broker = await peer(0, true);
  const controller = new AbortController();
  const cause = new Error('Stopped by the first PUBLISH');
  const ends: SessionEnd[] = [];
  const onMessage = vi.fn<() => void>(() => {
    if (mode === 'throw') throw cause;
    controller.abort(cause);
  });
  try {
    const client = await createBrowserClient({
      url: broker.url,
      clientId: 'prefix-handler-' + mode,
      signal: controller.signal,
      onMessage,
      onSessionEnd(event) {
        ends.push(event);
      },
    }).connect();
    const pending = client.ping();
    broker.sendWire([0x30, 5, 0, 1, 97, 0, 42, ...invalidHeader]);
    await expect(pending).rejects.toBe(cause);
    await expect(client.ping()).rejects.toBe(cause);
    await expect.poll(() => broker.closed).toBe(true);
    expect(onMessage).toHaveBeenCalledTimes(1);
    expect(ends).toHaveLength(1);
    const end = ends[0];
    if (end?.kind !== 'error') throw new Error('Expected error retirement');
    expect(end.error).toBe(cause);
    expect(broker.packets.slice(2)).toEqual([]);
  } finally {
    await broker.close();
  }
});

test('browser clients forward opt-in diagnostics', async () => {
  const broker = await peer();
  try {
    const events: unknown[] = [];
    const client = await createBrowserClient({
      url: broker.url,
      clientId: 'browser-diagnostics',
      onDiagnostic(event: unknown) {
        events.push(event);
      },
    }).connect();
    await client.ping();
    await client.disconnect();
    expect(events).toEqual([
      { kind: 'packet', direction: 'outbound', command: 'connect' },
      { kind: 'packet', direction: 'inbound', command: 'connack' },
      { kind: 'connection', state: 'active' },
      { kind: 'packet', direction: 'outbound', command: 'pingreq' },
      { kind: 'packet', direction: 'inbound', command: 'pingresp' },
      { kind: 'packet', direction: 'outbound', command: 'disconnect' },
      { kind: 'connection', state: 'retired' },
    ]);
  } finally {
    await broker.close();
  }
});

test('a message handler failure reaches the browser client before diagnostics', async () => {
  const broker = await peer(0, true);
  const controller = new AbortController();
  const original = new Error('handler failed');
  const replacement = new Error('diagnostics aborted');
  try {
    const client = await createBrowserClient({
      url: broker.url,
      clientId: 'diagnostic-handler',
      signal: controller.signal,
      onMessage() {
        throw original;
      },
      onDiagnostic(event) {
        if (event.kind === 'packet' && event.direction === 'inbound' && event.command === 'publish') controller.abort(replacement);
      },
    }).connect();
    const pending = client.ping();
    broker.sendWire([0x30, 4, 0, 1, 97, 0]);
    await expect(pending).rejects.toBe(original);
    expect(controller.signal.aborted).toBe(false);
  } finally {
    await broker.close();
  }
});

test('a throwing browser diagnostic option is read before opening the socket', async () => {
  const failure = new Error('diagnostic option access failed');
  let urlReads = 0;
  await expect(
    createBrowserClient({
      get url(): string {
        urlReads++;
        throw new Error('URL should not be read');
      },
      clientId: 'diagnostic-option',
      get onDiagnostic(): never {
        throw failure;
      },
    }).connect(),
  ).rejects.toBe(failure);
  expect(urlReads).toBe(0);
});
