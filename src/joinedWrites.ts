import { joinedBytes } from './nativeWriteBudget.js';
import type { ReadonlyBytes } from './util/bytes.js';

/**
 * Joins the packets of one synchronous burst, because each write to a socket costs far more than a small packet. MQTT 5
 * allows several packets in one WebSocket message [MQTT-6.0.0-2]. The first packet leaves at once, and the rest leave when
 * the caller's turn ends. After a turn with several packets the client expects another one, so the first packet of the
 * next turn waits with the rest. A client that writes one packet in each turn never waits.
 *
 * A socket from a custom agent can run application code inside `send`, and that code can publish. Every function
 * therefore updates the state before it sends, so such a packet follows the ones written before it.
 */
export function joinWrites<Chunk extends ReadonlyBytes>(
  send: (chunk: Chunk) => Promise<void>,
  join: (chunks: readonly ReadonlyBytes[], size: number) => Chunk,
) {
  // The packets of this turn, and of the last turn that wrote any.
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
      if (size >= joinedBytes) flush();
      return joined;
    },
  };
}
