import { once } from 'node:events';
import { createServer, Socket } from 'node:net';
import { expect, test, vi } from 'vitest';
import { encodePacket } from '../src/codec.js';
import { createTcpClient } from '../src/tcpClient.js';
import type { ReadonlyBytes } from '../src/util/bytes.js';
import { address } from './experiments/address.js';
import { startCancellationPeer } from './experiments/node-cancellation-peer.js';
import { startTcpPacketPeer } from './experiments/tcp-packet-peer.js';

test('a held TCP write cannot admit another publication before timeout', async () => {
  const peer = await startCancellationPeer('tcp');
  const controller = new AbortController();
  const writes = vi.spyOn(Socket.prototype, 'write');
  let owner: Socket | undefined;
  let restore: (() => void) | undefined;
  try {
    const client = await createTcpClient({
      ...address(peer),
      clientId: 'bounded-tcp',
      signal: controller.signal,
      maxPendingPublishes: 1,
      maxPendingPublishBytes: 32,
    }).connect();
    const connected: unknown = writes.mock.contexts.find(
      (candidate: unknown) => candidate instanceof Socket && candidate.remotePort === peer.port,
    );
    writes.mockRestore();
    if (!(connected instanceof Socket)) throw new Error('Expected client socket');
    owner = connected;
    const held = vi.spyOn(owner, '_write').mockImplementation(() => {});
    restore = () => {
      held.mockRestore();
    };
    const pending = client.publish('a', 'held').catch((reason: unknown) => reason);
    const queued = owner.writableLength;
    expect(queued).toBeGreaterThan(0);
    const excess = client.publish('a', 'excess').catch((reason: unknown) => reason);
    expect(owner.writableLength).toBe(queued);
    await expect(excess).resolves.toMatchObject({
      message: 'MQTT publication capacity exceeded: maxPendingPublishes. Pass wait: true to wait for a place',
    });
    const reason = new Error('stop held write');
    controller.abort(reason);
    await expect(pending).resolves.toBe(reason);
    await peer.peerClosed;
    expect(held).toHaveBeenCalledTimes(1);
    expect(peer.commands).toEqual(['connect']);
  } finally {
    writes.mockRestore();
    restore?.();
    owner?.destroy();
    await peer.close();
  }
});

test('submits the first TCP packet immediately and joins the rest of the turn in call order', async () => {
  const peer = await startTcpPacketPeer('ordered');
  const writes = vi.spyOn(Socket.prototype, 'write');
  let socket: Socket | undefined;
  try {
    const client = await createTcpClient({ host: peer.host, port: peer.port, clientId: 'wire-order' }).connect();
    const connected: unknown = writes.mock.contexts.find(
      (candidate: unknown) => candidate instanceof Socket && candidate.remotePort === peer.port,
    );
    writes.mockRestore();
    if (!(connected instanceof Socket)) throw new Error('Expected connected client socket');
    socket = connected;
    const single = vi.spyOn(socket, '_write');
    const first = client.publish('a', 'first');
    expect(single).toHaveBeenCalledTimes(1);
    const rest = [client.subscribe('a'), client.publish('a', 'second'), client.ping()];
    expect(single).toHaveBeenCalledTimes(1);
    await Promise.all([first, ...rest]);
    expect(single).toHaveBeenCalledTimes(2);
    await client.disconnect();
    await vi.waitFor(() => {
      expect(peer.commands).toEqual(['connect', 'publish', 'subscribe', 'publish', 'pingreq', 'disconnect']);
    });
  } finally {
    writes.mockRestore();
    socket?.destroy();
    await peer.close();
  }
});

test('aborting before the joined TCP write rejects each queued write with the caller error', async () => {
  const peer = await startCancellationPeer('tcp');
  const controller = new AbortController();
  const writes = vi.spyOn(Socket.prototype, 'write');
  let socket: Socket | undefined;
  try {
    const client = await createTcpClient({ ...address(peer), clientId: 'abort-native-batch', signal: controller.signal }).connect();
    const connected: unknown = writes.mock.contexts.find(
      (candidate: unknown) => candidate instanceof Socket && candidate.remotePort === peer.port,
    );
    writes.mockRestore();
    if (!(connected instanceof Socket)) throw new Error('Expected connected client socket');
    socket = connected;
    const single = vi.spyOn(socket, '_write');
    const operations = ['first', 'second', 'third'].map(async (payload) =>
      client.publish('a', payload).catch((reason: unknown) => reason),
    );
    expect(single).toHaveBeenCalledTimes(1);
    const error = new Error('aborted before the joined write');
    controller.abort(error);
    for (const outcome of await Promise.all(operations)) expect(outcome).toBe(error);
    await peer.peerClosed;
    // A PUBACK can wait with them, so the client hands the rest of the turn to the socket before it destroys it.
    expect(single).toHaveBeenCalledTimes(2);
  } finally {
    writes.mockRestore();
    socket?.destroy();
    await peer.close();
  }
});

test('writes the waiting TCP packets before refusing a control write at the native budget', async () => {
  const peer = await startTcpPacketPeer('ordered');
  try {
    const client = await createTcpClient({
      host: peer.host,
      port: peer.port,
      clientId: 'tcp-batch-budget',
      maxBufferedBytes: 40,
      reservedControlBytes: 0,
    }).connect();
    await Promise.all([client.publish('a', '.'.repeat(34)), client.publish('a', '.'.repeat(34)), client.ping()]);
    await client.disconnect();
    await vi.waitFor(() => {
      expect(peer.commands).toEqual(['connect', 'publish', 'publish', 'pingreq', 'disconnect']);
    });
  } finally {
    await peer.close();
  }
});

test('a burst of packets of every size arrives complete and in call order', async () => {
  const received: Buffer[] = [];
  const server = createServer((socket) => {
    socket.once('data', () => {
      socket.on('data', (chunk: ReadonlyBytes) => {
        received.push(Buffer.from(chunk));
      });
      socket.write(Uint8Array.of(0x20, 3, 0, 0, 0));
    });
  }).listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Expected a TCP address');
  try {
    // Frames of up to 64 bytes and from 1,025 bytes have memory of their own, and the others share it.
    const sizes = Array.from({ length: 90 }, (_, index) => [3, 90, 700, 100, 1500, 40_000][index % 6] ?? 0).concat(
      Array.from({ length: 60 }, () => 80),
    );
    const payloads = sizes.map((size, index) => new Uint8Array(size).fill(index));
    const client = await createTcpClient({
      host: '127.0.0.1',
      port: address.port,
      clientId: 'burst-sizes',
      maxPendingPublishes: sizes.length,
      maxBufferedBytes: 2 ** 21,
    }).connect();
    await Promise.all(payloads.map(async (payload) => client.publish('sizes', payload)));
    await client.disconnect();
    const expected = Buffer.concat([
      ...payloads.map((payload) => encodePacket({ cmd: 'publish', topic: 'sizes', payload })),
      encodePacket({ cmd: 'disconnect' }),
    ]);
    await vi.waitFor(() => {
      expect(received.reduce((total, { length }) => total + length, 0)).toBe(expected.length);
    });
    expect(Buffer.concat(received).equals(expected)).toBe(true);
  } finally {
    server.close();
  }
});

test.each([
  ['after a turn with several packets', 0],
  ['behind other packets of its turn', 2],
])('a handler failure still sends the PUBACK of the message before it %s', async (_name, replies) => {
  const received: Buffer[] = [];
  const server = createServer((socket) => {
    socket.once('data', () => {
      let delivered = false;
      socket.on('data', (chunk: ReadonlyBytes) => {
        received.push(Buffer.from(chunk));
        if (delivered || !Buffer.concat(received).includes('second')) return;
        delivered = true;
        socket.write(deliveries);
      });
      socket.on('error', () => {});
      socket.write(Uint8Array.of(0x20, 3, 0, 0, 0));
    });
  }).listen(0, '127.0.0.1');
  const deliveries = Uint8Array.of(0x32, 6, 0, 1, 97, 0, 1, 0, 0x32, 6, 0, 1, 97, 0, 2, 0);
  await once(server, 'listening');
  const address = server.address();
  if (address === null || typeof address === 'string') throw new Error('Expected a TCP address');
  let calls = 0;
  const failed = Promise.withResolvers<undefined>();
  try {
    const session = await createTcpClient({
      host: '127.0.0.1',
      port: address.port,
      clientId: 'last-puback',
      onMessage() {
        calls++;
        if (calls === 2) {
          failed.resolve(undefined);
          throw new Error('handler failed');
        }
        for (let reply = 0; reply < replies; reply++) session.publish('reply', String(reply)).catch(() => {});
      },
    }).connect();
    await Promise.all([session.publish('a', 'first'), session.publish('a', 'second')]);
    await failed.promise;
    await vi.waitFor(() => {
      expect(Buffer.concat(received).subarray(-4)).toEqual(Buffer.of(0x40, 2, 0, 1));
    });
  } finally {
    server.close();
  }
});
