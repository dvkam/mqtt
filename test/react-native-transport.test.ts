import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { readFileSync } from 'node:fs';
import { stripTypeScriptTypes } from 'node:module';
import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import type { ByteInbound, ByteTransport } from '../src/byteTransport.js';
import type { ReadonlyBytes } from '../src/util/bytes.js';

/**
 * Behaves like react-native-tcp-socket 6.4.5 on Android where the guide has to work around it. CI has no React Native, so
 * this keeps the reasons for the lines in the guide.
 */
class AndroidSocket extends EventEmitter {
  pending = true;
  /** What the peer got before the socket closed. */
  sent = 0;
  released = false;
  private closed = false;

  /** The native thread that connects has run. */
  connected(): void {
    this.pending = false;
    this.emit('connect');
  }
  setNoDelay(): this {
    return this;
  }
  write(bytes: ReadonlyBytes, _encoding: undefined, callback: () => void): boolean {
    if (this.pending || this.released) throw new Error('Socket is closed.');
    // A thread of its own writes. After the close it reports nothing.
    setTimeout(() => {
      if (this.closed) return;
      this.sent += bytes.length;
      callback();
    }, 10);
    return true;
  }
  end(): this {
    if (!this.released) this.release();
    return this;
  }
  destroy(): this {
    // The native lookup throws on a thread of the module, which ends the application.
    assert.ok(!this.pending, 'The application crashed');
    if (!this.released) this.release();
    return this;
  }
  private release(): void {
    this.released = true;
    queueMicrotask(() => {
      this.closed = true;
      this.emit('close');
    });
  }
}

type Open = (host: string, port: number) => ByteTransport;
type Guide = { default(module: Readonly<{ createConnection: () => AndroidSocket }>): Open };
const isGuide = (value: unknown): value is Guide =>
  typeof value === 'object' && value !== null && 'default' in value && typeof value.default === 'function';

async function guide(): Promise<{ socket: AndroidSocket; transport: ByteTransport }> {
  const socket = new AndroidSocket();
  const example = /^```ts\n(.*?)^```$/msu.exec(readFileSync('docs/recipes/react-native.md', 'utf8'))?.[1];
  assert.ok(example !== undefined);
  const program = stripTypeScriptTypes(example)
    .replace("import TcpSocket from 'react-native-tcp-socket';", '')
    .replace('export function tcpTransport(', 'export default (TcpSocket) => function tcpTransport(');
  const loaded: unknown = await import(/* @vite-ignore */ 'data:text/javascript,' + encodeURIComponent(program));
  assert.ok(isGuide(loaded));
  return { socket, transport: loaded.default({ createConnection: () => socket })('broker.example', 1883) };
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

test('an aborted open waits for the native socket before it destroys it', async () => {
  const { socket, transport } = await guide();
  const controller = new AbortController();
  const opening = transport.open(inbound(), { signal: controller.signal, timeoutMs: 1000 });
  controller.abort(new Error('mine'));
  await expect(opening).rejects.toThrow('mine');
  expect(socket.released).toBe(false);
  socket.connected();
  expect(socket.released).toBe(true);
});

test('an abort in the turn of the connect releases the socket', async () => {
  const { socket, transport } = await guide();
  const controller = new AbortController();
  const opening = transport.open(inbound(), { signal: controller.signal, timeoutMs: 1000 });
  socket.connected();
  controller.abort(new Error('mine'));
  await expect(opening).rejects.toThrow('mine');
  expect(socket.released).toBe(true);
});

test('a failure that brings no close rejects the open', async () => {
  const { socket, transport } = await guide();
  const read = inbound();
  const opening = transport.open(read, context());
  const failure = new Error('Unable to resolve host');
  socket.emit('error', failure);
  await expect(opening).rejects.toBe(failure);
  expect(read.fail).toHaveBeenCalledExactlyOnceWith(failure);
});

test('a graceful close lets the writes leave first', async () => {
  const { socket, transport } = await guide();
  const read = inbound();
  const opening = transport.open(read, context());
  socket.connected();
  const writer = await opening;
  const wake = vi.fn<() => void>();
  writer.onDrain?.(wake);
  const writes = [writer.write(new Uint8Array(3)), writer.write(new Uint8Array(4))];
  expect(writer.bufferedBytes).toBe(7);
  const closing = writer.close(false);
  await expect(writer.write(new Uint8Array(5))).rejects.toThrow('The transport is closed');
  await vi.advanceTimersByTimeAsync(10);
  await Promise.all([...writes, closing]);
  expect(socket.sent).toBe(7);
  expect(writer.bufferedBytes).toBe(0);
  expect(wake).toHaveBeenCalledTimes(2);
  expect(read.end).toHaveBeenCalledOnce();
  expect(vi.getTimerCount()).toBe(0);
  await writer.close(false);
  await writer.close(true);
});

test('a forced close rejects the writes that wait, also during a graceful close', async () => {
  const { socket, transport } = await guide();
  const opening = transport.open(inbound(), context());
  socket.connected();
  const writer = await opening;
  const write = writer.write(new Uint8Array(3));
  const graceful = writer.close(false);
  await Promise.all([expect(write).rejects.toThrow('The transport is closed'), writer.close(true), graceful]);
  expect(socket.released).toBe(true);
});

test('a write that throws stops the later writes and leaves no bytes behind', async () => {
  const { socket, transport } = await guide();
  const opening = transport.open(inbound(), context());
  socket.connected();
  const writer = await opening;
  const refused = new Error('Socket is closed.');
  const write = vi.spyOn(socket, 'write').mockImplementationOnce(() => {
    throw refused;
  });
  // The core does not wait for the first write, so the second one follows in the same turn.
  const writes = await Promise.allSettled([writer.write(new Uint8Array(20)), writer.write(new Uint8Array(5))]);
  expect(writes).toEqual([
    { status: 'rejected', reason: refused },
    { status: 'rejected', reason: refused },
  ]);
  expect(write).toHaveBeenCalledOnce();
  expect(writer.bufferedBytes).toBe(0);
  await writer.close(true);
  expect(socket.released).toBe(true);
});
