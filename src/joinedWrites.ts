import { joinedBytes } from './nativeWriteBudget.js';
import type { ReadonlyBytes } from './util/bytes.js';

/**
 * Joins the chunks of a synchronous burst because a socket write costs far more than a small packet. MQTT 5 allows
 * several packets in one WebSocket message [MQTT-6.0.0-2]. A chunk is one packet or a group of acknowledgments.
 * The first chunk leaves at once unless the previous turn wrote several chunks. In that case we expect another burst
 * and join the first chunk too. Sending the first group early lets the broker start work before a long burst ends.
 * Later groups use only the byte limit to avoid extra writes. The last partial write leaves at the end of the turn.
 *
 * A socket from a custom agent can run application code inside `send`, and that code can publish. Every function
 * therefore updates the state before it sends, so such a packet follows the ones written before it.
 */
export function joinWrites<Chunk extends ReadonlyBytes>(
  send: (chunk: Chunk) => Promise<void>,
  join: (chunks: readonly ReadonlyBytes[], size: number) => Chunk,
  firstGroupSize?: number,
  adaptive = false,
) {
  // The chunks of this turn and of the last turn that wrote any.
  let written = 0;
  let writtenBefore = 0;
  let sentGroup = false;
  let limit = adaptive ? undefined : firstGroupSize;
  let chunks: Chunk[] = [];
  let size = 0;
  let sent: Promise<void> | undefined;
  let settle = (_sent: Readonly<PromiseLike<void>>) => {};
  const dispatch = (held: readonly Chunk[], heldSize: number, heldSettle: (sent: Readonly<PromiseLike<void>>) => void) => {
    const [first] = held;
    if (first !== undefined) heldSettle(send(held.length === 1 ? first : join(held, heldSize)));
  };
  const flush = () => {
    if (chunks.length === 0) return;
    sentGroup = true;
    const held = chunks;
    const heldSize = size;
    const heldSettle = settle;
    chunks = [];
    size = 0;
    sent = undefined;
    dispatch(held, heldSize, heldSettle);
  };
  const endBurst = () => {
    writtenBefore = written;
    written = 0;
    flush();
    if (adaptive) limit = undefined;
  };
  return {
    flush,
    onInbound: () => {
      limit = firstGroupSize;
    },
    /** Bytes accepted here that the socket does not count yet. */
    waitingBytes: () => size,
    // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async function that returns the promise of `send` allocates a second one, about 49 bytes and 40 ns for every packet (test/bench/promise-forwarding.ts, recorded in docs/measurements.md).
    write(this: void, chunk: Chunk): Promise<void> {
      if (written++ === 0) {
        sentGroup = false;
        queueMicrotask(endBurst);
        if (writtenBefore < 2) return send(chunk);
      }
      let prev: Chunk[] | undefined;
      let prevSize = 0;
      const prevSettle = settle;
      if (size + chunk.length > joinedBytes && chunks.length > 0) {
        prev = chunks;
        prevSize = size;
        sentGroup = true;
        chunks = [];
        size = 0;
        sent = undefined;
      }
      chunks.push(chunk);
      size += chunk.length;
      const joined = (sent ??= new Promise((resolve) => {
        settle = resolve;
      }));
      if (prev !== undefined) dispatch(prev, prevSize, prevSettle);
      // A long packet gains nothing from waiting, and it would hold back the write budget until the turn ends.
      if (size >= joinedBytes || (!sentGroup && chunks.length === limit)) flush();
      return joined;
    },
  };
}
