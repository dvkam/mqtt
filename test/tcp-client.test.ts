import { EventEmitter, getEventListeners, once } from 'node:events';
import { createServer, Socket } from 'node:net';
import { setTimeout } from 'node:timers/promises';
import { generate, parser, type Packet } from 'mqtt-packet';
import { expect, test, vi } from 'vitest';
import { createTcpClient } from '../src/index.js';
import { PacketIdentifiers } from '../src/packetIdentifiers.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';

const connack: Packet = { cmd: 'connack', reasonCode: 0, sessionPresent: false };

async function broker(reply: (packet: ReadonlyDeep<Packet>) => Packet | undefined) {
  const sockets = new Set<Socket>();
  const commands: string[] = [];
  const events = new EventEmitter();
  let opened = 0;
  const server = createServer((socket) => {
    sockets.add(socket);
    socket.on('error', () => {});
    socket.on('close', () => {
      sockets.delete(socket);
      events.emit('peer-close');
    });
    opened++;
    const codec = { protocolVersion: 5 };
    const decoder = parser(codec);
    socket.on('data', (chunk: string | Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
      decoder.parse(typeof chunk === 'string' ? Buffer.from(chunk) : chunk);
    });
    decoder.on('packet', (packet: ReadonlyDeep<Packet>) => {
      commands.push(packet.cmd);
      events.emit(packet.cmd, socket);
      const response = reply(packet);
      if (response) socket.write(generate(response, codec));
    });
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Expected a TCP address');
  return {
    options: { host: '127.0.0.1', port: address.port, clientId: 'tcp-tracer' },
    opened: () => opened,
    commands,
    events,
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

test('messages keep their bytes while later reads use the same buffer', async () => {
  // Each message has a byte of its own, and the large ones span several reads.
  const payloads = Array.from({ length: 24 }, (_, index) => Buffer.alloc(index % 6 === 5 ? 150_000 : 1 + index * 40, index + 1));
  const codec = { protocolVersion: 5 };
  const bytes = Buffer.concat(
    payloads.map((payload, index) =>
      generate(
        { cmd: 'publish', topic: `kept/${String(index)}`, payload, qos: 1, messageId: index + 1, dup: false, retain: false },
        codec,
      ),
    ),
  );
  const peer = await broker((packet: Readonly<Pick<Packet, 'cmd'>>) => {
    if (packet.cmd === 'connect') return connack;
    return packet.cmd === 'pingreq' ? { cmd: 'pingresp' } : undefined;
  });
  peer.events.on('pingreq', (socket: Readonly<Pick<Socket, 'write'>>) => {
    socket.write(bytes);
  });
  try {
    const received: Readonly<{ topic: string; payload: Buffer }>[] = [];
    const all = Promise.withResolvers<void>();
    const client = await createTcpClient({
      ...peer.options,
      receiveMaximum: payloads.length,
      onMessage(message) {
        received.push(message);
        if (received.length === payloads.length) all.resolve();
      },
    }).connect();
    await client.ping();
    await all.promise;
    // Another read overwrites what the buffer still holds.
    await client.ping();
    expect(received.slice(0, payloads.length).map(({ topic }) => topic)).toEqual(
      payloads.map((_, index) => `kept/${String(index)}`),
    );
    for (const [index, payload] of payloads.entries()) expect(received[index]?.payload.equals(payload)).toBe(true);
    await client.disconnect();
  } finally {
    await peer.close();
  }
});

test('reasoned broker DISCONNECT rejects ping and closes TCP before fixture cleanup', async () => {
  const peer = await broker((packet: Readonly<Pick<Packet, 'cmd'>>) => {
    if (packet.cmd === 'connect') return connack;
    if (packet.cmd === 'pingreq') return { cmd: 'disconnect', reasonCode: 0x8e };
    return undefined;
  });
  try {
    const client = await createTcpClient(peer.options).connect();
    const closed = once(peer.events, 'peer-close');
    await expect(client.ping()).rejects.toMatchObject({
      message: 'MQTT broker disconnected',
      code: 'ERR_MQTT_BROKER_DISCONNECT',
      reasonCode: 0x8e,
    });
    await closed;
    expect(peer.commands).toEqual(['connect', 'pingreq']);
  } finally {
    await peer.close();
  }
});

test('opens no TCP connection during construction and one when connect is called', async () => {
  const peer = await broker((packet: Readonly<{ cmd: string }>) => (packet.cmd === 'connect' ? connack : undefined));
  try {
    const client = createTcpClient(peer.options);
    await setTimeout(25);
    expect(peer.opened()).toBe(0);
    const opening = client.connect();
    expect(client.connect()).toBe(opening);
    const connected = await opening;
    expect(peer.opened()).toBe(1);
    expect(peer.commands).toEqual(['connect']);
    const closed = once(peer.events, 'peer-close');
    await connected.disconnect();
    await closed;
    expect(peer.commands).toEqual(['connect', 'disconnect']);
  } finally {
    await peer.close();
  }
});

test('delivers QoS 0 messages with mutable Buffer payloads', async () => {
  const peer = await broker((packet: Readonly<Pick<Packet, 'cmd'>>) => {
    if (packet.cmd === 'connect') return connack;
    if (packet.cmd === 'publish')
      return {
        cmd: 'publish',
        qos: 0,
        dup: false,
        retain: false,
        topic: 'tcp/binary',
        payload: Buffer.from([0, 255, 128]),
      };
    return undefined;
  });
  const received: unknown[] = [];
  try {
    const client = await createTcpClient({
      ...peer.options,
      onMessage(message: Readonly<{ payload: unknown; qos: unknown; cmd: unknown }>) {
        received.push(message);
      },
    }).connect();
    await client.publish('tcp/binary', 'request');
    await vi.waitFor(() => {
      expect(received).toHaveLength(1);
      expect(received[0]).toMatchObject({ cmd: 'publish', qos: 0, payload: Buffer.from([0, 255, 128]) });
    });
    const message = received[0];
    if (typeof message !== 'object' || message === null || !('payload' in message) || !Buffer.isBuffer(message.payload))
      throw new Error('Expected a received Buffer');
    message.payload[0] = 42;
    expect(message.payload[0]).toBe(42);
    await client.disconnect();
  } finally {
    await peer.close();
  }
});

test('sends PINGREQ and waits for PINGRESP', async () => {
  const peer = await broker((packet: Readonly<{ cmd: string }>) => (packet.cmd === 'connect' ? connack : undefined));
  try {
    const client = await createTcpClient(peer.options).connect();
    const request = once(peer.events, 'pingreq');
    const ping = client.ping();
    let settled = false;
    void ping.then(
      () => {
        settled = true;
      },
      () => {
        settled = true;
      },
    );
    const requestArguments: unknown[] = await request;
    const [socket] = requestArguments;
    if (!(socket instanceof Socket)) throw new Error('Expected TCP socket');
    expect(settled).toBe(false);
    socket.write(Buffer.from([0xd0, 0]));
    await ping;
    await client.disconnect();
  } finally {
    await peer.close();
  }
});

test('preserves a CONNACK refusal code and closes without DISCONNECT', async () => {
  const peer = await broker((packet: ReadonlyDeep<Packet>) =>
    packet.cmd === 'connect' ? { cmd: 'connack', reasonCode: 0x87, sessionPresent: false } : undefined,
  );
  try {
    const closed = once(peer.events, 'peer-close');
    await expect(createTcpClient(peer.options).connect()).rejects.toMatchObject({ code: 'ERR_MQTT_REFUSED', reasonCode: 0x87 });
    await closed;
    expect(peer.commands).toEqual(['connect']);
  } finally {
    await peer.close();
  }
});

test('does not open a socket when the signal is already aborted', async () => {
  const peer = await broker(() => undefined);
  try {
    const controller = new AbortController();
    controller.abort();
    await expect(createTcpClient({ ...peer.options, signal: controller.signal }).connect()).rejects.toMatchObject({
      name: 'AbortError',
    });
    expect(peer.opened()).toBe(0);
  } finally {
    await peer.close();
  }
});

test('aborts while waiting for CONNACK and removes the signal listener', async () => {
  const peer = await broker(() => undefined);
  try {
    const controller = new AbortController();
    const request = once(peer.events, 'connect');
    const closed = once(peer.events, 'peer-close');
    const connecting = createTcpClient({ ...peer.options, signal: controller.signal }).connect();
    const reason = new Error('caller cancelled the handshake');
    const rejected = (async () => {
      await expect(connecting).rejects.toBe(reason);
    })();
    await request;
    controller.abort(reason);
    await rejected;
    await closed;
    expect(peer.commands).toEqual(['connect']);
    expect(getEventListeners(controller.signal, 'abort')).toEqual([]);
  } finally {
    await peer.close();
  }
});

test('disconnects once and rejects an outstanding SUBSCRIBE', async () => {
  const peer = await broker((packet: Readonly<{ cmd: string }>) => (packet.cmd === 'connect' ? connack : undefined));
  try {
    const controller = new AbortController();
    const client = await createTcpClient({ ...peer.options, signal: controller.signal }).connect();
    const request = once(peer.events, 'subscribe');
    const subscribed = client.subscribe('tcp/teardown');
    const rejected = (async () => {
      await expect(subscribed).rejects.toThrow('Client disconnected');
    })();
    await request;
    const closed = once(peer.events, 'peer-close');
    const closing = client.disconnect();
    expect(client.disconnect()).toBe(closing);
    await Promise.all([closing, rejected, closed]);
    await expect(client.publish('tcp/teardown', 'late')).rejects.toThrow('closing');
    expect(peer.commands).toEqual(['connect', 'subscribe', 'disconnect']);
    expect(getEventListeners(controller.signal, 'abort')).toEqual([]);
    controller.abort();
  } finally {
    await peer.close();
  }
});

test('closes the connection after a ping times out so a late reply cannot satisfy another ping', async () => {
  const peer = await broker((packet: Readonly<{ cmd: string }>) => (packet.cmd === 'connect' ? connack : undefined));
  try {
    const client = await createTcpClient({ ...peer.options, timeoutMs: 150 }).connect();
    const closed = once(peer.events, 'peer-close');
    await expect(client.ping()).rejects.toThrow('MQTT operation timed out');
    await closed;
    await expect(client.ping()).rejects.toThrow('MQTT operation timed out');
    expect(peer.commands).toEqual(['connect', 'pingreq']);
  } finally {
    await peer.close();
  }
});

test('closes TCP and rejects pending work when a message callback throws', async () => {
  const peer = await broker((packet: Readonly<{ cmd: string }>) => (packet.cmd === 'connect' ? connack : undefined));
  try {
    const reason = new Error('observer failed');
    const client = await createTcpClient({
      ...peer.options,
      onMessage: () => {
        throw reason;
      },
    }).connect();
    const request = once(peer.events, 'subscribe');
    const pending = client.subscribe('tcp/observer');
    const rejected = (async () => {
      await expect(pending).rejects.toBe(reason);
    })();
    const requestArguments: unknown[] = await request;
    const [socket] = requestArguments;
    if (!(socket instanceof Socket)) throw new Error('Expected TCP socket');
    const closed = once(peer.events, 'peer-close');
    socket.write(
      generate(
        {
          cmd: 'publish',
          topic: 'tcp/observer',
          payload: 'hello',
          qos: 0,
          dup: false,
          retain: false,
        },
        { protocolVersion: 5 },
      ),
    );
    await Promise.all([rejected, closed]);
    await expect(client.ping()).rejects.toBe(reason);
  } finally {
    await peer.close();
  }
});

test('reserves native TCP bytes for ping without overtaking corked publication data', async () => {
  const peer = await broker((packet: Readonly<Pick<Packet, 'cmd'>>) => {
    if (packet.cmd === 'connect') return connack;
    if (packet.cmd === 'pingreq') return { cmd: 'pingresp' };
    return undefined;
  });
  const writes = vi.spyOn(Socket.prototype, 'write');
  let owner: Socket | undefined;
  try {
    const options = { ...peer.options, maxBufferedBytes: 32, reservedControlBytes: 8 };
    const opening = createTcpClient(options).connect();
    options.maxBufferedBytes = 1;
    options.reservedControlBytes = 1;
    const client = await opening;
    const connected: unknown = writes.mock.contexts.find(
      (candidate: unknown) => candidate instanceof Socket && candidate.remotePort === peer.options.port,
    );
    writes.mockRestore();
    if (!(connected instanceof Socket)) throw new Error('Expected TCP client socket');
    owner = connected;
    owner.cork();
    const published = client.publish('a', 'x'.repeat(18)).catch((reason: unknown) => reason);
    expect(owner.writableLength).toBe(24);
    const excess = client.publish('a', '').catch((reason: unknown) => reason);
    expect(owner.writableLength).toBe(24);
    await expect(excess).resolves.toMatchObject({ message: 'TCP write budget exceeded' });
    const waiting = client.publish('b', '', { wait: true });
    const ping = client.ping();
    expect(owner.writableLength).toBe(26);
    expect(peer.commands).toEqual(['connect']);
    owner.uncork();
    await expect(published).resolves.toBeUndefined();
    await Promise.all([ping, waiting]);
    await client.ping();
    expect(peer.commands).toEqual(['connect', 'publish', 'pingreq', 'publish', 'pingreq']);
    await client.disconnect();
  } finally {
    writes.mockRestore();
    owner?.uncork();
    owner?.destroy();
    await peer.close();
  }
});

test.each([
  { defect: 'two results for one filter', bytes: [0x90, 5, 0, 1, 0, 0, 0] },
  { defect: 'zero packet identifier', bytes: [0x90, 4, 0, 0, 0, 0] },
  { defect: 'reserved reason with a coalesced suffix', bytes: [0x90, 4, 0, 1, 0, 17, 0x30, 4, 0, 1, 97, 0] },
])('reports a SUBACK protocol error over TCP for $defect', async ({ bytes }: Readonly<{ bytes: readonly number[] }>) => {
  const notices: number[] = [];
  const peer = await broker((packet: ReadonlyDeep<Packet>) => {
    if (packet.cmd === 'connect') return connack;
    if (packet.cmd === 'disconnect' && packet.reasonCode !== undefined) notices.push(packet.reasonCode);
    return undefined;
  });
  try {
    const onMessage = vi.fn<() => void>();
    const client = await createTcpClient({ ...peer.options, onMessage }).connect();
    const request = once(peer.events, 'subscribe');
    const closed = once(peer.events, 'peer-close');
    const pending = client.subscribe('a').catch((reason: unknown) => reason);
    const event: unknown[] = await request;
    const socket = event[0];
    if (!(socket instanceof Socket)) throw new Error('Expected the broker socket');
    socket.write(Buffer.from(bytes));
    const failure = await pending;
    expect(failure).toMatchObject({ reasonCode: 0x82 });
    await expect(client.ping()).rejects.toBe(failure);
    expect(onMessage).not.toHaveBeenCalled();
    await closed;
    expect(notices).toEqual([0x82]);
  } finally {
    await peer.close();
  }
});

test('reports a parser-rejected SUBACK before CONNACK', async () => {
  const peer = await broker(() => undefined);
  try {
    const request = once(peer.events, 'connect');
    const closed = once(peer.events, 'peer-close');
    const pending = createTcpClient(peer.options)
      .connect()
      .catch((reason: unknown) => reason);
    const event: unknown[] = await request;
    const socket = event[0];
    if (!(socket instanceof Socket)) throw new Error('Expected the broker socket');
    socket.write(Buffer.from([0x90, 4, 0, 1, 0, 17]));
    expect(await pending).toMatchObject({ reasonCode: 0x82 });
    await closed;
    expect(peer.commands).toEqual(['connect', 'disconnect']);
  } finally {
    await peer.close();
  }
});

test('rejects an unsent QoS 1 publication without retiring a corked TCP session', async () => {
  const acceptedIdentifiers: number[] = [];
  const peer = await broker((packet: Readonly<{ cmd: string; messageId?: number }>) => {
    if (packet.cmd === 'connect') return { ...connack, properties: { receiveMaximum: 1 } };
    if (packet.cmd === 'pingreq') return { cmd: 'pingresp' };
    if (packet.cmd === 'publish' && packet.messageId !== undefined) {
      acceptedIdentifiers.push(packet.messageId);
      return { cmd: 'puback', messageId: packet.messageId };
    }
    return undefined;
  });
  const writes = vi.spyOn(Socket.prototype, 'write');
  const leases = vi.spyOn(PacketIdentifiers.prototype, 'reserve');
  let owner: Socket | undefined;
  try {
    const client = await createTcpClient({
      ...peer.options,
      maxBufferedBytes: 32,
      reservedControlBytes: 8,
      maxPendingPublishes: 2,
    }).connect();
    const connected: unknown = writes.mock.contexts.find(
      (candidate: unknown) => candidate instanceof Socket && candidate.remotePort === peer.options.port,
    );
    writes.mockRestore();
    if (!(connected instanceof Socket)) throw new Error('Expected TCP client socket');
    owner = connected;
    owner.cork();
    const held = client.publish('a', 'x'.repeat(18)).catch((error: unknown) => error);
    expect(owner.writableLength).toBe(24);
    const refused = client.publish('a', 'refused', { qos: 1 });
    const lease = leases.mock.results[0];
    if (lease?.type !== 'return') throw new Error('Expected reserved packet identifier');
    const release = vi.spyOn(lease.value, 'release');
    await expect(refused).rejects.toThrow('TCP write budget exceeded');
    expect(owner.writableLength).toBe(24);
    expect(release).toHaveBeenCalledTimes(1);
    const ping = client.ping().catch((error: unknown) => error);
    expect(owner.writableLength).toBe(26);
    expect(peer.commands).toEqual(['connect']);
    owner.uncork();
    await expect(held).resolves.toBeUndefined();
    await expect(ping).resolves.toBeUndefined();
    await client.publish('a', 'accepted', { qos: 1 });
    const closed = once(peer.events, 'peer-close');
    await client.disconnect();
    await closed;
    expect(acceptedIdentifiers).toEqual([2]);
    expect(peer.commands).toEqual(['connect', 'publish', 'pingreq', 'publish', 'disconnect']);
  } finally {
    leases.mockRestore();
    writes.mockRestore();
    owner?.uncork();
    owner?.destroy();
    await peer.close();
  }
});

test('an abort while the options are read closes the socket at once', async () => {
  const peer = await broker(() => undefined);
  const controller = new AbortController();
  const { host, ...options } = peer.options;
  const client = createTcpClient({
    ...options,
    signal: controller.signal,
    // A server that never answers the TLS handshake keeps the attempt open.
    tls: {},
    get host() {
      controller.abort();
      return host;
    },
  });
  await expect(client.connect()).rejects.toBe(controller.signal.reason);
  await peer.close();
});
