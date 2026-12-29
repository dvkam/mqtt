import type { ReadonlyBytes } from './util/bytes.js';

/** Bounds the copy and the length of a joined message, because a broker can limit the length. */
const JOINED_BYTES = 16 * 1024;

/**
 * Joins the packets of one synchronous burst, because each WebSocket message costs far more than a small packet. MQTT 5
 * allows several packets in one message [MQTT-6.0.0-2]. The first packet leaves at once, so a single one never waits.
 * The rest leave when the caller's turn ends.
 */
export class WebSocketWrites<Chunk extends ReadonlyBytes> {
  private readonly send: (chunk: Chunk) => Promise<void>;
  private readonly join: (chunks: readonly ReadonlyBytes[], size: number) => Chunk;
  private burst = false;
  private chunks: Chunk[] = [];
  private size = 0;
  private sent?: Promise<void>;
  private settle?: (sent: Readonly<PromiseLike<void>>) => void;

  constructor(send: (chunk: Chunk) => Promise<void>, join: (chunks: readonly ReadonlyBytes[], size: number) => Chunk) {
    this.send = send;
    this.join = join;
  }

  /** Bytes accepted here that the socket does not count yet. */
  get waitingBytes(): number {
    return this.size;
  }

  // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async function that returns the promise of `send` allocates a second one, about 49 bytes and 40 ns for every packet (test/bench/promise-forwarding.ts, recorded in docs/measurements.md).
  readonly write = (chunk: Chunk): Promise<void> => {
    if (!this.burst) {
      this.burst = true;
      queueMicrotask(this.endBurst);
      return this.send(chunk);
    }
    if (this.size + chunk.length > JOINED_BYTES) this.flush();
    this.chunks.push(chunk);
    this.size += chunk.length;
    this.sent ??= new Promise((resolve) => {
      this.settle = resolve;
    });
    return this.sent;
  };

  flush(): void {
    const { chunks, size, settle } = this;
    const [first] = chunks;
    if (first === undefined) return;
    this.chunks = [];
    this.size = 0;
    this.sent = undefined;
    settle?.(this.send(chunks.length === 1 ? first : this.join(chunks, size)));
  }

  private readonly endBurst = (): void => {
    this.flush();
    this.burst = false;
  };
}
