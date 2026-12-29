import type { ReadonlyBytes } from './util/bytes.js';

/** Bounds the copy and the length of a joined message, because a broker can limit the length. */
const JOINED_BYTES = 16 * 1024;

interface Batch<Chunk> {
  readonly chunks: Chunk[];
  size: number;
  readonly sent: Promise<void>;
  readonly settle: (sent: Readonly<PromiseLike<void>>) => void;
}

/**
 * Joins the packets of one synchronous burst, because each WebSocket message costs far more than a small packet. MQTT 5
 * allows several packets in one message [MQTT-6.0.0-2]. The first packet leaves at once, so a single one never waits.
 * The rest leave when the caller's turn ends.
 *
 * A socket from a custom agent can run application code inside `send`, and that code can publish. Every method therefore
 * updates its state before it sends, so such a packet follows the ones written before it.
 */
export class WebSocketWrites<Chunk extends ReadonlyBytes> {
  private readonly send: (chunk: Chunk) => Promise<void>;
  private readonly join: (chunks: readonly ReadonlyBytes[], size: number) => Chunk;
  private burst = false;
  private waiting?: Batch<Chunk>;

  constructor(send: (chunk: Chunk) => Promise<void>, join: (chunks: readonly ReadonlyBytes[], size: number) => Chunk) {
    this.send = send;
    this.join = join;
  }

  /** Bytes accepted here that the socket does not count yet. */
  get waitingBytes(): number {
    return this.waiting?.size ?? 0;
  }

  // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async function that returns the promise of `send` allocates a second one, about 49 bytes and 40 ns for every packet (test/bench/promise-forwarding.ts, recorded in docs/measurements.md).
  readonly write = (chunk: Chunk): Promise<void> => {
    if (!this.burst) {
      this.burst = true;
      queueMicrotask(this.endBurst);
      return this.send(chunk);
    }
    const { waiting } = this;
    if (waiting !== undefined && waiting.size + chunk.length <= JOINED_BYTES) {
      waiting.chunks.push(chunk);
      waiting.size += chunk.length;
      return waiting.sent;
    }
    const { promise: sent, resolve: settle } = Promise.withResolvers<void>();
    this.waiting = { chunks: [chunk], size: chunk.length, sent, settle };
    if (waiting !== undefined) this.submit(waiting.chunks, waiting.size, waiting.settle);
    return sent;
  };

  flush(): void {
    const { waiting } = this;
    this.waiting = undefined;
    if (waiting !== undefined) this.submit(waiting.chunks, waiting.size, waiting.settle);
  }

  private submit(chunks: readonly Chunk[], size: number, settle: Batch<Chunk>['settle']): void {
    const [first] = chunks;
    if (first !== undefined) settle(this.send(chunks.length === 1 ? first : this.join(chunks, size)));
  }

  private readonly endBurst = (): void => {
    this.burst = false;
    this.flush();
  };
}
