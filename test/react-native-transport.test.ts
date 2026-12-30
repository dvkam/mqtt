import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { stripTypeScriptTypes } from 'node:module';
import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import type { ByteInbound, ByteTransport } from '../src/byteTransport.js';
import { withJoinedWrites } from '../src/portableClient.js';

/** Behaves like NitroWebSocket of react-native-nitro-websockets 1.5.0 on Android. CI has no React Native. */
class NitroSocket {
  readyState = 'CONNECTING';
  protocol = 'mqtt';
  bufferedAmount = 0;
  onopen: (() => void) | null = null;
  onmessage: ((event: Readonly<{ data: string; isBinary: boolean; binaryData?: Readonly<ArrayBuffer> }>) => void) | null = null;
  onerror: ((message: string) => void) | null = null;
  onclose: ((event: Readonly<{ code: number; reason: string }>) => void) | null = null;
  readonly sent: number[][] = [];

  open(): void {
    this.readyState = 'OPEN';
    this.onopen?.();
  }
  /** The module reports every failure to connect as an error and then a close. */
  fail(message: string): void {
    this.readyState = 'CLOSED';
    this.onerror?.(message);
    this.onclose?.({ code: 1006, reason: '' });
  }
  finish(): void {
    this.readyState = 'CLOSED';
    this.bufferedAmount = 0;
    this.onclose?.({ code: 1000, reason: '' });
  }
  send(data: Readonly<ArrayBuffer>): void {
    if (this.readyState !== 'OPEN') return;
    this.bufferedAmount += data.byteLength;
    this.sent.push([...new Uint8Array(data)]);
  }
  close(): void {
    if (this.readyState !== 'CLOSED') this.readyState = 'CLOSING';
  }
}

type Guide = { default(socket: () => NitroSocket, join: typeof withJoinedWrites): (url: string) => ByteTransport };
const isGuide = (value: unknown): value is Guide =>
  typeof value === 'object' && value !== null && 'default' in value && typeof value.default === 'function';

/** Runs the transport as the guide shows it, over one socket that the test controls. */
async function guide(): Promise<{ socket: NitroSocket; transport: ByteTransport }> {
  const example = /^```ts\n(.*?)^```$/msu.exec(readFileSync('docs/recipes/react-native.md', 'utf8').replaceAll('\r\n', '\n'))?.[1];
  assert.ok(example !== undefined);
  const program = stripTypeScriptTypes(example)
    .replace(/^import .* from 'durable-mqtt';$/mu, '')
    .replace("import { NitroWebSocket } from 'react-native-nitro-websockets';", '')
    .replace('new NitroWebSocket(', 'create(')
    .replace('export function webSocketTransport(', 'export default (create, withJoinedWrites) => function webSocketTransport(');
  const loaded: unknown = await import(/* @vite-ignore */ 'data:text/javascript,' + encodeURIComponent(program));
  assert.ok(isGuide(loaded));
  const socket = new NitroSocket();
  return { socket, transport: loaded.default(() => socket, withJoinedWrites)('wss://broker.example/mqtt') };
}

const inbound = () => ({
  bytes: vi.fn<ByteInbound['bytes']>(),
  end: vi.fn<ByteInbound['end']>(),
  fail: vi.fn<ByteInbound['fail']>(),
});
const context = () => ({ signal: new AbortController().signal, timeoutMs: 1000 });

beforeEach(() => {
  vi.useFakeTimers();
});
afterEach(() => {
  vi.useRealTimers();
});

test('passes bytes in both directions', async () => {
  const { socket, transport } = await guide();
  const read = inbound();
  const opening = transport.open(read, context());
  socket.open();
  const writer = await opening;
  await writer.write(Uint8Array.of(1, 2));
  // The module can only send a whole buffer, so a view must not bring its neighbors along.
  await writer.write(Uint8Array.of(7, 3, 4, 7).subarray(1, 3));
  expect(socket.sent).toEqual([
    [1, 2],
    [3, 4],
  ]);
  expect(writer.bufferedBytes).toBe(4);
  socket.onmessage?.({ data: '', isBinary: true, binaryData: Uint8Array.of(5).buffer });
  expect(read.bytes).toHaveBeenCalledExactlyOnceWith(Uint8Array.of(5));
  expect(read.fail).not.toHaveBeenCalled();
  socket.onmessage?.({ data: 'text', isBinary: false });
  expect(read.fail).toHaveBeenCalledOnce();
});

test('sends every eight chunks of a repeated burst and counts the remaining bytes', async () => {
  const { socket, transport } = await guide();
  const opening = transport.open(inbound(), context());
  socket.open();
  const writer = await opening;
  await Promise.all([writer.write(Uint8Array.of(1)), writer.write(Uint8Array.of(2))]);
  const burst = [];
  for (let index = 0; index < 31; index++) burst.push(writer.write(Uint8Array.of(index)));
  expect(writer.bufferedBytes).toBe(33);
  expect(socket.bufferedAmount).toBe(26);
  burst.push(writer.write(Uint8Array.of(31)));
  expect(writer.bufferedBytes).toBe(34);
  expect(socket.bufferedAmount).toBe(34);
  await Promise.all(burst);
  const values = Array.from({ length: 32 }, (_, index) => index);
  expect(socket.sent).toEqual([[1], [2], values.slice(0, 8), values.slice(8, 16), values.slice(16, 24), values.slice(24)]);
  expect(writer.bufferedBytes).toBe(34);
});

test('reports why the module could not connect', async () => {
  const { socket, transport } = await guide();
  const read = inbound();
  const opening = transport.open(read, context());
  socket.fail('conn fail: ECONNREFUSED');
  await expect(opening).rejects.toThrow('conn fail: ECONNREFUSED');
  expect(read.fail).toHaveBeenCalledOnce();
});

test.each([false, true])('an abort closes the socket (open in the same turn: %s)', async (opens) => {
  const { socket, transport } = await guide();
  const controller = new AbortController();
  const opening = transport.open(inbound(), { signal: controller.signal, timeoutMs: 1000 });
  if (opens) socket.open();
  controller.abort(new Error('mine'));
  await expect(opening).rejects.toThrow('mine');
  expect(socket.readyState).toBe('CLOSING');
});

test('refuses a broker without the subprotocol mqtt', async () => {
  const { socket, transport } = await guide();
  socket.protocol = '';
  const opening = transport.open(inbound(), context());
  socket.open();
  await expect(opening).rejects.toThrow('subprotocol mqtt');
  expect(socket.readyState).toBe('CLOSING');
});

test('a write after the peer began to close rejects', async () => {
  const { socket, transport } = await guide();
  const opening = transport.open(inbound(), context());
  socket.open();
  const writer = await opening;
  socket.readyState = 'CLOSING';
  await expect(writer.write(Uint8Array.of(1))).rejects.toThrow('is closed');
  expect(socket.sent).toEqual([]);
});

test('a write after one that failed rejects and does not reach the socket', async () => {
  const { socket, transport } = await guide();
  const opening = transport.open(inbound(), context());
  socket.open();
  const writer = await opening;
  const send = vi.spyOn(socket, 'send').mockImplementationOnce(() => {
    throw new Error('refused');
  });
  const outcomes = [writer.write(Uint8Array.of(1)), writer.write(Uint8Array.of(2))];
  await expect(outcomes[0]).rejects.toThrow('refused');
  await expect(outcomes[1]).rejects.toThrow('refused');
  expect(socket.readyState).toBe('OPEN');
  expect(send).toHaveBeenCalledOnce();
});

test.each([false, true])('a write after the close started rejects (forced: %s)', async (force) => {
  const { socket, transport } = await guide();
  const opening = transport.open(inbound(), context());
  socket.open();
  const writer = await opening;
  // The state must not matter, so this socket stays open.
  vi.spyOn(socket, 'close').mockImplementation(() => {});
  const closing = writer.close(force);
  await expect(writer.write(Uint8Array.of(1))).rejects.toThrow('is closed');
  expect(socket.sent).toEqual([]);
  socket.finish();
  await closing;
});

test('a graceful close waits for the socket, and at most for the operation timeout', async () => {
  for (const answers of [true, false]) {
    const { socket, transport } = await guide();
    const opening = transport.open(inbound(), context());
    socket.open();
    const writer = await opening;
    const settled = vi.fn<() => void>();
    const closing = writer.close(false).then(settled);
    await expect(writer.write(Uint8Array.of(1))).rejects.toThrow('is closed');
    await vi.advanceTimersByTimeAsync(999);
    expect(settled).not.toHaveBeenCalled();
    if (answers) socket.finish();
    else await vi.advanceTimersByTimeAsync(1);
    await closing;
    expect(vi.getTimerCount()).toBe(0);
    await writer.close(true);
  }
});

test('a forced close does not wait', async () => {
  const { socket, transport } = await guide();
  const opening = transport.open(inbound(), context());
  socket.open();
  const writer = await opening;
  await writer.close(true);
  expect(socket.readyState).toBe('CLOSING');
  await expect(writer.write(Uint8Array.of(1))).rejects.toThrow('is closed');
});
