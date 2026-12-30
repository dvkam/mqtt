import { joinedBytes } from './nativeWriteBudget.js';
import type { ReadonlyBytes } from './util/bytes.js';

/**
 * Joins the chunks of a synchronous burst because a socket write costs far more than a small packet. MQTT 5 allows
 * several packets in one WebSocket message [MQTT-6.0.0-2]. A chunk is one packet or a group of acknowledgments.
 * The first chunk leaves at once unless the previous turn wrote several chunks. In that case we expect another burst
 * and join the first chunk too. A chunk limit lets the broker start work before a long burst ends. The last partial
 * write leaves at the end of the turn.
 *
 * A socket from a custom agent can run application code inside `send`, and that code can publish. Every function
 * therefore updates the state before it sends, so such a packet follows the ones written before it.
 */
export function joinWrites<Chunk extends ReadonlyBytes>(
  send: (chunk: Chunk) => Promise<void>,
  join: (chunks: readonly ReadonlyBytes[], size: number) => Chunk,
  maxChunks?: number,
) {
  // The chunks of this turn and of the last turn that wrote any.
  let written = 0;
  let writtenBefore = 0;
  let chunks: Chunk[] = [];
  let size = 0;
  let sent: Promise<void> | undefined;
  let settle = (_sent: Readonly<PromiseLike<void>>) => {};
  /** Empty the state and return the function that sends what it held. */
  const release = () => {
    const [first] = chunks;
    if (first === undefined) return undefined;
    const held = { chunks, size, settle };
    chunks = [];
    size = 0;
    sent = undefined;
    return () => {
      held.settle(send(held.chunks.length === 1 ? first : join(held.chunks, held.size)));
    };
  };
  const flush = () => {
    release()?.();
  };
  const endBurst = () => {
    writtenBefore = written;
    written = 0;
    flush();
  };
  return {
    flush,
    /** Bytes accepted here that the socket does not count yet. */
    waitingBytes: () => size,
    // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async function that returns the promise of `send` allocates a second one, about 49 bytes and 40 ns for every packet (test/bench/promise-forwarding.ts, recorded in docs/measurements.md).
    write(this: void, chunk: Chunk): Promise<void> {
      if (written++ === 0) {
        queueMicrotask(endBurst);
        if (writtenBefore < 2) return send(chunk);
      }
      const full = size + chunk.length > joinedBytes ? release() : undefined;
      chunks.push(chunk);
      size += chunk.length;
      const joined = (sent ??= new Promise((resolve) => {
        settle = resolve;
      }));
      full?.();
      // A long packet gains nothing from waiting, and it would hold back the write budget until the turn ends.
      if (size >= joinedBytes || chunks.length === maxChunks) flush();
      return joined;
    },
  };
}
