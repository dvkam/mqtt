import { expect, test } from 'vitest';
import { FifoQueue } from '../src/fifoQueue.js';

test('an empty queue has no item, also after it was drained and cleared', () => {
  const queue = new FifoQueue<{ id: number }>();
  expect(queue.shift()).toBeUndefined();
  queue.push({ id: 1 });
  expect(queue.shift()).toEqual({ id: 1 });
  expect(queue.shift()).toBeUndefined();
  queue.push({ id: 2 });
  queue.push({ id: 3 });
  queue.clear();
  expect(queue.shift()).toBeUndefined();
  queue.push({ id: 4 });
  expect(queue.shift()).toEqual({ id: 4 });
});

// The lengths lie around the point where the queue copies the rest of its array.
test.each([1, 1023, 1024, 1025, 2047, 2048, 2049, 5000])('items leave in order at a steady length of %i', (length) => {
  const queue = new FifoQueue<{ id: number }>();
  let pushed = 0;
  let taken = 0;
  let misplaced = 0;
  while (pushed < length) queue.push({ id: pushed++ });
  for (let turn = 0; turn < length * 3; turn++) {
    if (queue.shift()?.id !== taken++) misplaced++;
    queue.push({ id: pushed++ });
  }
  while (taken < pushed) if (queue.shift()?.id !== taken++) misplaced++;
  expect(misplaced).toBe(0);
  expect(queue.shift()).toBeUndefined();
});
