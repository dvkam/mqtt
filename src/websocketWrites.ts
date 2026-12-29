import type { ReadonlyBytes } from './util/bytes.js';

/** Bounds the copy and the length of a joined message, because a broker can limit the length. */
const JOINED_BYTES = 16 * 1024;

/**
 * Joins the packets of one synchronous burst, because each WebSocket message costs far more than a small packet. MQTT 5
 * allows several packets in one message [MQTT-6.0.0-2]. The first packet leaves at once, so a single one never waits.
 * The rest leave when the caller's turn ends.
 *
 * A socket from a custom agent can run application code inside `send`, and that code can publish. Every function
 * therefore updates the state before it sends, so such a packet follows the ones written before it.
 */
export function joinWrites<Chunk extends ReadonlyBytes>(
  send: (chunk: Chunk) => Promise<void>,
  join: (chunks: readonly ReadonlyBytes[], size: number) => Chunk,
) {
  let burst = false;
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
    burst = false;
    flush();
  };
  return {
    flush,
    /** Bytes accepted here that the socket does not count yet. */
    waitingBytes: () => size,
    // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async function that returns the promise of `send` allocates a second one, about 49 bytes and 40 ns for every packet (test/bench/promise-forwarding.ts, recorded in docs/measurements.md).
    write(this: void, chunk: Chunk): Promise<void> {
      if (!burst) {
        burst = true;
        queueMicrotask(endBurst);
        return send(chunk);
      }
      const full = size + chunk.length > JOINED_BYTES ? release() : undefined;
      chunks.push(chunk);
      size += chunk.length;
      const joined = (sent ??= new Promise((resolve) => {
        settle = resolve;
      }));
      full?.();
      // A long packet gains nothing from waiting, and it would hold back the write budget until the turn ends.
      if (size >= JOINED_BYTES) flush();
      return joined;
    },
  };
}
