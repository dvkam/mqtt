import { expect, test, vi } from 'vitest';
import { withJoinedWrites, type ByteWriter, type ReadonlyBytes } from '../src/portableClient.js';

const byte = (value: number) => Uint8Array.of(value);

function recorder() {
  const events: (number[] | boolean)[] = [];
  const writer: ByteWriter = {
    bufferedBytes: 0,
    async write(chunk: ReadonlyBytes) {
      events.push([...chunk]);
      return Promise.resolve();
    },
    async close(force) {
      events.push(force);
      return Promise.resolve();
    },
  };
  return { writer, events };
}

test.each([true, false])('flushes before close(%s) and refuses reentrant writes during close', async (force) => {
  const { writer, events } = recorder();
  const joined = withJoinedWrites(writer);
  let nested: Promise<void> | undefined;
  const write = writer.write.bind(writer);
  writer.write = async (chunk) => {
    if (chunk[0] === 2) nested = joined.write(byte(4));
    return write(chunk);
  };
  const writes = [joined.write(byte(1)), joined.write(byte(2)), joined.write(byte(3))];
  const closing = joined.close(force);
  expect(events).toEqual([[1], [2, 3], force]);
  await expect(nested).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT', fatal: true });
  await Promise.all([...writes, closing]);
  await expect(joined.write(byte(5))).rejects.toThrow('closed');
  expect(events).toEqual([[1], [2, 3], force]);
});

test.each(['throw', 'reject'])('a group failure (%s) reaches every caller and stops later writes', async (mode) => {
  const { writer } = recorder();
  const error = new Error('failed group');
  const write = vi.spyOn(writer, 'write').mockResolvedValueOnce();
  if (mode === 'throw') {
    write.mockImplementationOnce(() => {
      throw error;
    });
  } else write.mockRejectedValueOnce(error);
  const joined = withJoinedWrites(writer);
  const first = joined.write(byte(1));
  const second = joined.write(byte(2));
  const third = joined.write(byte(3));
  expect(second).toBe(third);
  await first;
  await expect(second).rejects.toBe(error);
  await expect(third).rejects.toBe(error);
  await expect(joined.write(byte(4))).rejects.toBe(error);
  expect(write).toHaveBeenCalledTimes(2);
});

test('a direct write keeps the writer promise and latches its rejection before the caller can retry', async () => {
  const { writer } = recorder();
  const first = Promise.withResolvers<void>();
  const second = Promise.withResolvers<void>();
  const write = vi.spyOn(writer, 'write').mockReturnValueOnce(first.promise).mockReturnValueOnce(second.promise);
  const joined = withJoinedWrites(writer);
  const one = joined.write(byte(1));
  const two = joined.write(new Uint8Array(8193));
  expect(one).toBe(first.promise);
  expect(two).toBe(second.promise);
  const error = new Error('first failure');
  const retry = two.catch(async () => joined.write(byte(3)));
  second.reject(error);
  await expect(retry).rejects.toBe(error);
  first.reject(new Error('later failure'));
  await expect(one).rejects.toThrow('later failure');
  await expect(joined.write(byte(4))).rejects.toBe(error);
  expect(write).toHaveBeenCalledTimes(2);
});

test('a synchronous throw rejects the group being flushed and the group started reentrantly', async () => {
  const { writer } = recorder();
  const joined = withJoinedWrites(writer);
  const error = new Error('overflow flush');
  let nested: Promise<void> | undefined;
  const write = vi
    .spyOn(writer, 'write')
    .mockResolvedValueOnce()
    .mockImplementation(() => {
      nested = joined.write(byte(4));
      throw error;
    });
  const first = joined.write(byte(1));
  const prefix = joined.write(new Uint8Array(8192));
  expect(joined.write(byte(2))).toBe(prefix);
  const next = joined.write(new Uint8Array(8192));
  expect(nested).toBe(next);
  await first;
  await expect(prefix).rejects.toBe(error);
  await expect(next).rejects.toBe(error);
  expect(write).toHaveBeenCalledTimes(2);
});

test.each([true, false])('a synchronous throw during close(%s) settles the group and still closes the writer', async (force) => {
  const { writer, events } = recorder();
  const failure = new Error('last PUBACK failed');
  const joined = withJoinedWrites(writer);
  const first = joined.write(byte(1));
  const pending = joined.write(byte(2));
  expect(joined.write(byte(3))).toBe(pending);
  vi.spyOn(writer, 'write').mockImplementation(() => {
    throw failure;
  });
  const closing = joined.close(force);
  await expect(pending).rejects.toBe(failure);
  await Promise.all([first, closing]);
  expect(events).toEqual([[1], force]);
});

test('a reentrant write follows the chunk that filled the previous group', async () => {
  const { writer } = recorder();
  const joined = withJoinedWrites(writer);
  const values: number[] = [];
  let nested: Promise<void> | undefined;
  writer.write = async (chunk: ReadonlyBytes) => {
    values.push(chunk.length);
    if (chunk.length === 2) nested = joined.write(byte(5));
    return Promise.resolve();
  };
  await Promise.all([joined.write(byte(1)), joined.write(byte(2)), joined.write(byte(3)), joined.write(new Uint8Array(16_384))]);
  await nested;
  expect(values).toEqual([1, 2, 16_384, 1]);
});

test('joins two half-sized chunks but sends larger chunks immediately without copying', async () => {
  const { writer } = recorder();
  const write = vi.spyOn(writer, 'write').mockResolvedValue(undefined);
  const joined = withJoinedWrites(writer);
  await Promise.all([joined.write(byte(1)), joined.write(byte(2))]);
  write.mockClear();
  const first = joined.write(new Uint8Array(8192));
  expect(joined.bufferedBytes).toBe(8192);
  const second = joined.write(new Uint8Array(8192));
  expect(first).toBe(second);
  expect(write.mock.calls[0]?.[0]).toHaveLength(16_384);
  await second;
  const large = new Uint8Array(8193);
  const sent = joined.write(large);
  expect(write.mock.calls[1]?.[0]).toBe(large);
  expect(joined.bufferedBytes).toBe(0);
  await sent;
});

test('a chunk that overflows the byte limit starts the next eight before a reentrant write', async () => {
  const { writer } = recorder();
  const joined = withJoinedWrites(writer);
  const sizes: number[] = [];
  const sent: Promise<void>[] = [];
  writer.write = async (chunk: ReadonlyBytes) => {
    sizes.push(chunk.length);
    if (chunk.length === 8193) sent.push(joined.write(byte(3)));
    return Promise.resolve();
  };
  sent.push(joined.write(byte(1)), joined.write(new Uint8Array(8192)), joined.write(byte(2)));
  const first = joined.write(new Uint8Array(8192));
  for (let index = 0; index < 6; index++) sent.push(joined.write(byte(4)));
  expect(sizes).toEqual([1, 8193, 8199]);
  expect(sent.at(-1)).toBe(first);
  await Promise.all([first, ...sent]);
});

test('a large chunk takes a waiting prefix with it before returning', async () => {
  const { writer } = recorder();
  const write = vi.spyOn(writer, 'write').mockResolvedValue(undefined);
  const joined = withJoinedWrites(writer);
  const sent = [joined.write(byte(1)), joined.write(byte(2)), joined.write(new Uint8Array(8193))];
  expect(write.mock.calls[1]?.[0]).toHaveLength(8194);
  expect(write.mock.calls[1]?.[0][0]).toBe(2);
  expect(joined.bufferedBytes).toBe(0);
  await Promise.all(sent);
});

test('wakes listeners present at settlement before the caller resumes and reports a throw separately', async () => {
  const { writer } = recorder();
  const accepted = Promise.withResolvers<void>();
  vi.spyOn(writer, 'write').mockReturnValue(accepted.promise);
  writer.onDrain = () => () => {};
  const joined = withJoinedWrites(writer);
  const events: string[] = [];
  const error = new Error('listener failure');
  const queued = vi.spyOn(globalThis, 'queueMicrotask').mockImplementation(() => {});
  try {
    const sent = joined.write(new Uint8Array(8193));
    expect(sent).toBe(accepted.promise);
    const done = sent.then(() => events.push('caller'));
    const remove = joined.onDrain?.(() => {
      events.push('removed');
    });
    joined.onDrain?.(() => {
      events.push('first');
      throw error;
    });
    joined.onDrain?.(() => {
      events.push('last');
    });
    remove?.();
    accepted.resolve();
    await done;
    expect(events).toEqual(['first', 'last', 'caller']);
    expect(queued).toHaveBeenCalledTimes(1);
    expect(queued.mock.calls[0]?.[0]).toThrow(error);
  } finally {
    queued.mockRestore();
  }
});

test('counts held bytes and their frame, forwards hooks with their receiver and wakes after a flush', async () => {
  const wake = vi.fn<() => void>();
  const remove = vi.fn<() => void>();
  const writer = {
    bufferedBytes: 4,
    frameOverhead(length: number) {
      return this.bufferedBytes + length;
    },
    onDrain(listener: () => void) {
      expect(this).toBe(writer);
      expect(listener).toBe(wake);
      return remove;
    },
    async write() {
      expect(this).toBe(writer);
      return Promise.resolve();
    },
    async close() {
      expect(this).toBe(writer);
      return Promise.resolve();
    },
  };
  const joined = withJoinedWrites(writer);
  expect(joined.frameOverhead?.(1)).toBe(5);
  const unlisten = joined.onDrain?.(wake);
  const sent = [joined.write(byte(1)), joined.write(byte(2)), joined.write(byte(3))];
  expect(joined.bufferedBytes).toBe(4 + 2 + 6);
  writer.bufferedBytes = -1;
  expect(joined.bufferedBytes).toBe(-1);
  writer.bufferedBytes = 0;
  await Promise.all(sent);
  expect(joined.bufferedBytes).toBe(0);
  expect(wake).toHaveBeenCalled();
  unlisten?.();
  expect(remove).toHaveBeenCalledOnce();
  wake.mockClear();
  await joined.write(byte(4));
  expect(wake).not.toHaveBeenCalled();
  await joined.close(false);
});
