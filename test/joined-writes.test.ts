// MQTT-6.0.0-2 lets one WebSocket message hold several packets. The clients use it for the packets of one turn.
import { once } from 'node:events';
import { parser, type Packet } from 'mqtt-packet';
import { afterEach, describe, expect, test, vi } from 'vitest';
import { WebSocketServer, type RawData } from 'ws';
import { createBrowserClient } from '../src/browserClient.js';
import type { ClientFactory } from '../src/session.js';
import type { ReadonlyBytes, ReadonlyDeep } from '../src/util/bytes.js';
import { createWebSocketClient } from '../src/ws.js';
import { joinWrites } from '../src/joinedWrites.js';

function recorder(firstGroupSize?: number) {
  const messages: number[][] = [];
  const state: { failure?: Error } = {};
  const writes = joinWrites<ReadonlyBytes>(
    async (chunk) => {
      if (state.failure) return Promise.reject(state.failure);
      messages.push([...chunk]);
      return Promise.resolve();
    },
    (chunks, size) => Buffer.concat(chunks, size),
    firstGroupSize,
  );
  return { messages, state, writes };
}

describe('joinWrites', () => {
  test('sends the first packet at once and the rest of the turn as one message in call order', async () => {
    const { messages, writes } = recorder();
    const settled = [1, 2, 3, 4].map(async (byte) => writes.write(Uint8Array.of(byte, byte)));
    expect(messages).toEqual([[1, 1]]);
    expect(writes.waitingBytes()).toBe(6);
    await Promise.all(settled);
    expect(messages).toEqual([
      [1, 1],
      [2, 2, 3, 3, 4, 4],
    ]);
    expect(writes.waitingBytes()).toBe(0);
  });

  test('joins the whole turn after a turn with several packets, until a turn has only one', async () => {
    const { messages, writes } = recorder();
    const turn = async (...bytes: readonly number[]): Promise<number> => {
      const settled = bytes.map(async (byte) => writes.write(Uint8Array.of(byte)));
      const sentAtOnce = messages.length;
      await Promise.all(settled);
      return sentAtOnce;
    };
    expect(await turn(1, 2)).toBe(1);
    expect(messages).toEqual([[1], [2]]);
    expect(await turn(3, 4, 5)).toBe(2);
    expect(messages.slice(2)).toEqual([[3, 4, 5]]);
    // The client waits for the rest of this turn too, but there is none.
    expect(await turn(6)).toBe(3);
    expect(await turn(7)).toBe(5);
    expect(messages.slice(3)).toEqual([[6], [7]]);
  });

  test('a flush takes the first packet of a turn that waits for the rest', async () => {
    const { messages, writes } = recorder();
    await Promise.all([1, 2].map(async (byte) => writes.write(Uint8Array.of(byte))));
    const waiting = writes.write(Uint8Array.of(3));
    expect(writes.waitingBytes()).toBe(1);
    writes.flush();
    expect(messages).toEqual([[1], [2], [3]]);
    expect(writes.waitingBytes()).toBe(0);
    await waiting;
  });

  test('a flush in the middle of a turn keeps the order and joins what follows', async () => {
    const { messages, writes } = recorder();
    const settled = [1, 2].map(async (byte) => writes.write(Uint8Array.of(byte)));
    writes.flush();
    expect(messages).toEqual([[1], [2]]);
    expect(writes.waitingBytes()).toBe(0);
    settled.push(...[3, 4].map(async (byte) => writes.write(Uint8Array.of(byte))));
    expect(messages).toHaveLength(2);
    await Promise.all(settled);
    expect(messages).toEqual([[1], [2], [3, 4]]);
  });

  test('a full group leaves before the turn ends and the next group has its own outcome', async () => {
    const sent: number[][] = [];
    const second = Promise.withResolvers<void>();
    const writes = joinWrites<ReadonlyBytes>(
      async (chunk) => {
        sent.push([...chunk]);
        if (sent.length === 2) return second.promise;
        return Promise.resolve();
      },
      (chunks, size) => Buffer.concat(chunks, size),
      2,
    );
    const first = writes.write(Uint8Array.of(1));
    const group = writes.write(Uint8Array.of(2, 3));
    expect(writes.write(Uint8Array.of(4))).toBe(group);
    expect(sent).toEqual([[1], [2, 3, 4]]);
    expect(writes.waitingBytes()).toBe(0);
    const tail = writes.write(Uint8Array.of(5));
    expect(tail).not.toBe(group);
    expect(writes.waitingBytes()).toBe(1);
    const error = new Error('second write failed');
    second.reject(error);
    await expect(group).rejects.toBe(error);
    await Promise.all([first, tail]);
    expect(sent).toEqual([[1], [2, 3, 4], [5]]);
    expect(writes.waitingBytes()).toBe(0);
  });

  test('a joined message stays within 16 KiB, and a longer packet goes alone and at once', async () => {
    const { messages, writes } = recorder();
    const sizes = [1, 16_000, 384, 1, 5, 6, 16_385];
    const settled = sizes.map(async (size, index) => writes.write(new Uint8Array(size).fill(index)));
    // Nothing waits for the end of the turn after the long packet.
    expect(writes.waitingBytes()).toBe(0);
    expect(messages).toHaveLength(4);
    await Promise.all(settled);
    expect(messages.map((message: readonly number[]) => message.length)).toEqual([1, 16_384, 12, 16_385]);
    expect(messages.flat()).toEqual(sizes.flatMap((size, index) => Array.from({ length: size }, () => index)));
  });

  test('the chunk limit stops applying once a group leaves at the byte limit', async () => {
    const { messages, writes } = recorder(3);
    for (const size of [16_384, 16_382]) {
      const settled = [1, size, 2, 3, 4, 5].map(async (length) => writes.write(new Uint8Array(length)));
      expect(writes.waitingBytes()).toBe(14);
      await Promise.all(settled);
    }
    expect(messages.map((message: readonly number[]) => message.length)).toEqual([1, 16_384, 14, 16_383, 14]);
  });

  test('keeps the call order when sending a packet writes another one', async () => {
    // A group can leave early because it reached the chunk limit or the byte limit.
    for (const [sends, before, limit] of [
      [1, [1]],
      [2, [1, 2, 3, 4], 2],
      [2, [1, 16_383, 2, 3, 4], 2],
      [2, [1, 16_383, 2]],
      [2, [1, 16_384, 1]],
      [2, [1, 2, 'flush', 3]],
      [2, [1, 2, 3]],
    ] as const) {
      const messages: number[][] = [];
      const calls: number[] = [];
      const settled: Promise<void>[] = [];
      const write = (size: number) => {
        calls.push(calls.length);
        settled.push(writes.write(new Uint8Array(size).fill(calls.length - 1)));
      };
      const writes = joinWrites<ReadonlyBytes>(
        async (chunk) => {
          messages.push([...new Set(chunk)]);
          if (messages.length === sends) write(4);
          return Promise.resolve();
        },
        (chunks, size) => Buffer.concat(chunks, size),
        limit,
      );
      for (const step of before) {
        if (step === 'flush') writes.flush();
        else write(step);
      }
      await Promise.resolve();
      write(5);
      await Promise.all(settled);
      expect(messages.flat()).toEqual(calls);
      expect(writes.waitingBytes()).toBe(0);
    }
  });

  test('every packet of a message that the socket refuses rejects with its error', async () => {
    const { messages, state, writes } = recorder();
    const first = writes.write(Uint8Array.of(1));
    const rest = [2, 3].map(async (byte) => writes.write(Uint8Array.of(byte)).catch((reason: unknown) => reason));
    state.failure = new Error('closed');
    await first;
    expect(await Promise.all(rest)).toEqual([state.failure, state.failure]);
    expect(messages).toEqual([[1]]);
    delete state.failure;
    // The next message settles its own packets, not those of the message before it.
    await Promise.all([4, 5].map(async (byte) => writes.write(Uint8Array.of(byte))));
    expect(messages).toEqual([[1], [4, 5]]);
  });
});

async function broker() {
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0 });
  await once(server, 'listening');
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Expected a TCP address');
  const messages: string[][] = [];
  server.on('connection', (socket) => {
    const decoder = parser({ protocolVersion: 5 });
    let packets: string[] = [];
    decoder.on('packet', (packet: ReadonlyDeep<Packet>) => {
      packets.push(packet.cmd === 'publish' ? String(packet.payload) : packet.cmd);
      if (packet.cmd === 'connect') socket.send(Uint8Array.of(0x20, 3, 0, 0, 0));
    });
    socket.on('message', (data: ReadonlyDeep<RawData>) => {
      packets = [];
      if (Buffer.isBuffer(data)) decoder.parse(data);
      messages.push(packets);
    });
  });
  return { server, messages, url: 'ws://127.0.0.1:' + address.port };
}

afterEach(() => {
  vi.unstubAllGlobals();
});

type Options = Readonly<{ url: string; clientId: string; maxBufferedBytes?: number }>;
type Create = (options: Options) => { client: ClientFactory; abort: () => void };
const createNode: Create = (options) => {
  const controller = new AbortController();
  return {
    client: createWebSocketClient({ ...options, signal: controller.signal }),
    abort: () => {
      controller.abort(new Error('stop'));
    },
  };
};
const createBrowser: Create = (options) => {
  const controller = new AbortController();
  return {
    client: createBrowserClient({ ...options, signal: controller.signal }),
    abort: () => {
      controller.abort(new Error('stop'));
    },
  };
};
const payload = 'x'.repeat(80);
// The publication budget of 900 bytes fits ten 86-byte packets. In Node, ws hands the first one to the system at once.
// The browser still counts the first packet and the next eight, even after handing them to the socket.
const clients: readonly (readonly [string, Create, number, readonly number[]])[] = [
  ['the Node client', createNode, 11, [1, 10]],
  ['the browser client', createBrowser, 10, [1, 8, 1]],
];

test('a browser burst skips the early eight-chunk split when no inbound traffic arrived', async () => {
  const peer = await broker();
  try {
    const session = await createBrowser({ url: peer.url, clientId: 'burst' }).client.connect();
    const packets = Array.from({ length: 64 }, (_, index) => String(index));
    for (const burst of [packets.slice(0, 32), packets.slice(32)]) {
      await Promise.all(burst.map(async (value) => session.publish('t', value)));
    }
    await session.disconnect();
    await expect.poll(() => peer.messages.flat()).toEqual(['connect', ...packets, 'disconnect']);
    expect(peer.messages.map((group: readonly string[]) => group.length)).toEqual([1, 1, 8, 23, 32, 1]);
  } finally {
    peer.server.close();
  }
});

test('only the first joined group of a browser burst leaves after eight chunks when replies arrive', async () => {
  const peer = await broker();
  try {
    const arrived = Promise.withResolvers<void>();
    const session = await createBrowserClient({
      url: peer.url,
      clientId: 'burst-replies',
      onMessage() {
        arrived.resolve();
      },
    }).connect();
    const packets = Array.from({ length: 64 }, (_, index) => String(index));
    await Promise.all(packets.slice(0, 32).map(async (value) => session.publish('t', value)));
    for (const socket of peer.server.clients) socket.send(Uint8Array.of(0x30, 4, 0, 1, 97, 0));
    await arrived.promise;
    await Promise.all(packets.slice(32).map(async (value) => session.publish('t', value)));
    await session.disconnect();
    await expect.poll(() => peer.messages.flat()).toEqual(['connect', ...packets, 'disconnect']);
    expect(peer.messages.map((group: readonly string[]) => group.length)).toEqual([1, 1, 8, 23, 8, 24, 1]);
  } finally {
    peer.server.close();
  }
});

test('a browser burst caches socket.bufferedAmount until send or turn end', async () => {
  const peer = await broker();
  try {
    const session = await createBrowser({ url: peer.url, clientId: 'cached-buffered' }).client.connect();
    const reads = vi.spyOn(WebSocket.prototype, 'bufferedAmount', 'get');
    // Warm up into steady-state burst joining with no inbound traffic.
    await Promise.all(Array.from({ length: 32 }, async (_, index) => session.publish('t', String(index))));
    reads.mockClear();
    await Promise.all(Array.from({ length: 32 }, async (_, index) => session.publish('t', String(index))));
    expect(reads).toHaveBeenCalledTimes(1);
    await session.disconnect();
  } finally {
    peer.server.close();
  }
});

describe.each(clients)('%s', (_name, create, admitted, groups) => {
  test('joins the publications of one turn and sends DISCONNECT after them', async () => {
    const peer = await broker();
    try {
      const session = await create({ url: peer.url, clientId: 'joined' }).client.connect();
      const publishes = ['a', 'b', 'c', 'd'].map(async (payload) => session.publish('t', payload));
      const closing = session.disconnect();
      await Promise.all(publishes);
      await closing;
      await expect.poll(() => peer.messages.flat()).toEqual(['connect', 'a', 'b', 'c', 'd', 'disconnect']);
      expect(peer.messages.slice(0, 3)).toEqual([['connect'], ['a'], expect.arrayContaining(['b', 'c', 'd'])]);
    } finally {
      peer.server.close();
    }
  });

  test('an abort still hands over the packets published before it in the same turn', async () => {
    const peer = await broker();
    try {
      const { client, abort } = create({ url: peer.url, clientId: 'aborted' });
      const session = await client.connect();
      const packets = Array.from({ length: 10 }, (_, index) => String(index));
      const publishes = packets.map(async (value) => session.publish('t', value));
      abort();
      await Promise.allSettled(publishes);
      await expect.poll(() => peer.messages.flat()).toEqual(['connect', ...packets]);
    } finally {
      peer.server.close();
    }
  });

  test('counts the packets that wait for the end of the turn against the write budget', async () => {
    const peer = await broker();
    try {
      const session = await create({ url: peer.url, clientId: 'budget', maxBufferedBytes: 1200 }).client.connect();
      const outcomes = await Promise.all(
        Array.from({ length: 12 }, async () =>
          session.publish('t', payload).then(
            () => 'sent',
            (reason: unknown) => (reason instanceof Error ? reason.message : reason),
          ),
        ),
      );
      expect(outcomes).toEqual(outcomes.map((_outcome, index) => (index < admitted ? 'sent' : 'WebSocket write budget exceeded')));
      await session.disconnect();
      await expect.poll(() => peer.messages.flat().at(-1)).toBe('disconnect');
      expect(peer.messages.map((packets: readonly string[]) => packets.length)).toEqual([1, ...groups, 1]);
    } finally {
      peer.server.close();
    }
  });
});
