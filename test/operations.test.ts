import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { Operations, type DeadlineOwner } from '../src/operations.js';

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
});

afterEach(() => {
  vi.useRealTimers();
});

const timedOut = new Error('timed out');

/** Operations with a budget of 100 ms. A session that lets `patient` owners take longer would do so while it closes. */
function session(patient: readonly DeadlineOwner[] = []) {
  const expired: [DeadlineOwner, number][] = [];
  const operations: Operations = new Operations(100, (owner) => {
    expired.push([owner, performance.now() - start]);
    if (!patient.includes(owner)) operations.retire(timedOut);
  });
  const start = performance.now();
  return { operations, expired };
}

async function never(): Promise<never> {
  return new Promise<never>(() => {});
}

async function outcome(operation: Readonly<Promise<unknown>>): Promise<unknown> {
  return operation.catch((reason: unknown) => reason);
}

test('operations share one timer, and each keeps its own deadline', async () => {
  const { operations, expired } = session();
  const gates = [Promise.withResolvers<number>(), Promise.withResolvers<number>()];
  const pending: Promise<number>[] = [];
  for (const { promise } of gates) {
    pending.push(operations.run(async () => promise));
    vi.advanceTimersByTime(30);
  }
  const stalled = outcome(operations.run(never));
  expect(vi.getTimerCount()).toBe(1);
  for (const [index, gate] of gates.entries()) gate.resolve(index);
  await expect(Promise.all(pending)).resolves.toEqual([0, 1]);
  // The third operation started at 60 ms.
  vi.advanceTimersByTime(99);
  expect(expired).toEqual([]);
  vi.advanceTimersByTime(1);
  expect(expired).toEqual([['operation', 160]]);
  await expect(stalled).resolves.toBe(timedOut);
  expect(vi.getTimerCount()).toBe(0);
});

test.each([1, 2, 3, 4])(
  '%i of four operations settle in any order, and the others and a later one keep their deadlines',
  async (settled) => {
    const orders = (left: readonly number[]): readonly (readonly number[])[] =>
      left.length === 0 ? [[]] : left.flatMap((id) => orders(left.filter((other) => other !== id)).map((rest) => [id, ...rest]));
    for (const order of orders([0, 1, 2, 3])) {
      const { operations, expired } = session();
      const gates = [0, 1, 2, 3].map(() => Promise.withResolvers<number>());
      const outcomes: Promise<unknown>[] = [];
      for (const { promise } of gates) {
        outcomes.push(outcome(operations.run(async () => promise)));
        vi.advanceTimersByTime(10);
      }
      const failure = new Error('operation failed');
      for (const [index, id] of order.slice(0, settled).entries()) {
        if (index === 1) gates[id]?.reject(failure);
        else gates[id]?.resolve(id);
        expect(await outcomes[id]).toBe(index === 1 ? failure : id);
      }
      outcomes.push(outcome(operations.run(never)));
      const pending = [...order.slice(settled), 4];
      // The operation with number `id` started at 10 * id.
      const deadline = 100 + 10 * Math.min(...pending);
      vi.advanceTimersByTime(deadline - 41);
      expect(expired).toEqual([]);
      vi.advanceTimersByTime(1);
      expect(expired).toEqual([['operation', deadline]]);
      for (const id of pending) expect(await outcomes[id]).toBe(timedOut);
      expect(vi.getTimerCount()).toBe(0);
    }
  },
);

test('sequential operations start no timer each', async () => {
  const { operations } = session();
  const schedule = vi.spyOn(globalThis, 'setTimeout');
  try {
    for (let index = 0; index < 1000; index++) await operations.run(async () => Promise.resolve());
    expect(schedule).toHaveBeenCalledTimes(1);
  } finally {
    schedule.mockRestore();
  }
});

test('an operation that may take longer keeps running, and a later one still times out at its own deadline', async () => {
  const { operations, expired } = session(['outbound-publish']);
  const gate = Promise.withResolvers<string>();
  const patient = operations.run(async () => gate.promise, 'outbound-publish');
  vi.advanceTimersByTime(40);
  const late = outcome(operations.run(never, 'operation'));
  vi.advanceTimersByTime(60);
  expect(expired).toEqual([['outbound-publish', 100]]);
  vi.advanceTimersByTime(39);
  expect(expired).toHaveLength(1);
  vi.advanceTimersByTime(1);
  expect(expired).toEqual([
    ['outbound-publish', 100],
    ['operation', 140],
  ]);
  await expect(late).resolves.toBe(timedOut);
  await expect(outcome(patient)).resolves.toBe(timedOut);
});

test('an operation that starts after a patient one expired alone has a timer', async () => {
  const { operations, expired } = session(['outbound-publish']);
  const patient = outcome(operations.run(never, 'outbound-publish'));
  vi.advanceTimersByTime(100);
  expect(vi.getTimerCount()).toBe(0);
  const late = outcome(operations.run(never));
  vi.advanceTimersByTime(100);
  expect(expired).toEqual([
    ['outbound-publish', 100],
    ['operation', 200],
  ]);
  await expect(Promise.all([patient, late])).resolves.toEqual([timedOut, timedOut]);
});

test('retirement rejects pending and later operations with its first reason and clears the timer', async () => {
  const { operations } = session();
  const pending = [outcome(operations.run(never)), outcome(operations.run(never))];
  operations.retire(timedOut);
  operations.retire(new Error('later'));
  expect(vi.getTimerCount()).toBe(0);
  await expect(Promise.all(pending)).resolves.toEqual([timedOut, timedOut]);
  const start = vi.fn<() => Promise<void>>();
  await expect(operations.run(start)).rejects.toBe(timedOut);
  expect(start).not.toHaveBeenCalled();
});

test('an operation that ends the session while it starts rejects with that reason', async () => {
  const { operations } = session();
  await expect(
    operations.run(async () => {
      operations.retire(timedOut);
      return Promise.resolve('sent');
    }),
  ).rejects.toBe(timedOut);
});

test('a timed operation keeps its deadline and passes on its own outcome', async () => {
  const { operations, expired } = session(['outbound-publish']);
  const failure = new Error('operation failed');
  await expect(operations.time(async () => Promise.resolve('answered'), 'outbound-publish')).resolves.toBe('answered');
  await expect(operations.time(async () => Promise.reject(failure), 'outbound-publish')).rejects.toBe(failure);
  vi.advanceTimersByTime(100);
  expect(expired).toEqual([]);
  const gate = Promise.withResolvers<string>();
  const slow = operations.time(async () => gate.promise, 'outbound-publish');
  vi.advanceTimersByTime(100);
  expect(expired).toEqual([['outbound-publish', 200]]);
  gate.resolve('late');
  await expect(slow).resolves.toBe('late');
});

test('a timed operation settles after the session ended, when its own promise does', async () => {
  const { operations } = session();
  const gate = Promise.withResolvers<string>();
  const settled = vi.fn<(result: unknown) => void>();
  const pending = operations.time(async () => gate.promise, 'outbound-publish');
  const observed = outcome(pending).then(settled);
  const other = outcome(operations.run(never));
  operations.retire(timedOut);
  await expect(other).resolves.toBe(timedOut);
  expect(settled).not.toHaveBeenCalled();
  gate.reject(timedOut);
  await observed;
  expect(settled).toHaveBeenCalledWith(timedOut);
  expect(vi.getTimerCount()).toBe(0);
  const start = vi.fn<() => Promise<void>>();
  await expect(operations.time(start, 'outbound-publish')).rejects.toBe(timedOut);
  expect(start).not.toHaveBeenCalled();
});

test('an idle timer does not hold a Node process open, and a pending operation does', async () => {
  vi.useRealTimers();
  const { operations } = session();
  const timers = () => process.getActiveResourcesInfo().filter((name) => name === 'Timeout').length;
  const before = timers();
  const gate = Promise.withResolvers<void>();
  const pending = operations.run(async () => gate.promise);
  expect(timers()).toBe(before + 1);
  gate.resolve();
  await pending;
  expect(timers()).toBe(before);
  const next = operations.run(async () => gate.promise);
  expect(timers()).toBe(before + 1);
  await next;
  operations.retire(timedOut);
});
