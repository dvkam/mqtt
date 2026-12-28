interface PendingWrite {
  readonly expiry: number;
  readonly reject: (reason: unknown) => void;
  previous: PendingWrite | undefined;
  next: PendingWrite | undefined;
  settled: boolean;
}
interface WriteTimer {
  readonly expiry: number;
  handle?: ReturnType<typeof setTimeout> | number;
  wake?: (expiry: number) => void;
}

/** Keep one deadline timer for the session's QoS 0 writes. Each write retains its own expiry. */
export class QosZeroWrites {
  // The writes in the order they started, which is also their deadline order. Links cost less per write than a Map entry.
  private first?: PendingWrite;
  private last?: PendingWrite;
  private readonly timeoutMs: number;
  private readonly onTimeout: () => void;
  private timer?: WriteTimer;
  private stopped?: Error;
  /** Whether a write completed since the last Keep Alive check, which clears it. */
  wrote = false;

  constructor(timeoutMs: number, onTimeout: () => void) {
    this.timeoutMs = timeoutMs;
    this.onTimeout = onTimeout;
  }

  // oxlint-disable-next-line typescript/promise-function-async -- Removing this suppression would cost performance, because an async method would allocate a second promise around this one for every QoS 0 publish. publish in src/portable.ts awaits the returned promise, and test/bench/packed-qos0.ts measures that path.
  run(write: () => Promise<void>, release: () => void): Promise<void> {
    if (this.stopped) {
      release();
      return Promise.reject(this.stopped);
    }
    const { promise, resolve, reject } = Promise.withResolvers<void>();
    const { last, timer } = this;
    const expiry = performance.now() + this.timeoutMs;
    const pending: PendingWrite = { expiry, reject, previous: last, next: undefined, settled: false };
    if (last === undefined) this.first = pending;
    else last.next = pending;
    this.last = pending;
    if (timer?.handle === undefined) this.arm(this.timeoutMs, expiry);
    else if (last === undefined) {
      timer.wake = this.wake;
      if (typeof timer.handle === 'object') timer.handle.ref();
    }
    // Whether the write settles its publish. It does not once the session has ended.
    const settle = (): boolean => {
      if (this.first !== undefined && this.first.expiry <= performance.now()) this.onTimeout();
      release();
      if (pending.settled) return false;
      pending.settled = true;
      const { previous, next } = pending;
      if (previous === undefined) this.first = next;
      else previous.next = next;
      if (next === undefined) this.last = previous;
      else next.previous = previous;
      if (this.first === undefined && this.timer !== undefined) {
        // An idle timer can be reused. Drop the session reference and let an idle Node process exit.
        this.timer.wake = undefined;
        if (typeof this.timer.handle === 'object') this.timer.handle.unref();
      }
      return true;
    };
    const failed = (reason: unknown) => {
      if (settle()) reject(reason);
    };
    try {
      void write().then(() => {
        this.wrote = true;
        if (settle()) resolve();
      }, failed);
    } catch (reason) {
      failed(reason);
    }
    return promise;
  }

  retire(reason: Readonly<Error>): void {
    if (this.stopped) return;
    this.stopped = reason;
    clearTimeout(this.timer?.handle);
    this.timer = undefined;
    for (let pending = this.first; pending !== undefined; pending = pending.next) {
      pending.settled = true;
      pending.reject(reason);
    }
    this.first = undefined;
    this.last = undefined;
  }

  private arm(delay: number, expiry: number): void {
    const timer: WriteTimer = { expiry, wake: this.wake };
    // The callback reads only `timer`, so a pending idle timer keeps no reference to this object.
    timer.handle = setTimeout(() => {
      const wake = timer.wake;
      timer.handle = undefined;
      timer.wake = undefined;
      wake?.(timer.expiry);
    }, delay);
    this.timer = timer;
  }

  private readonly wake = (expiry: number): void => {
    this.timer = undefined;
    // Every write has the same budget, so insertion order is deadline order.
    const earliest = this.first?.expiry;
    if (earliest === undefined) return;
    const remaining = earliest - Math.max(expiry, performance.now());
    if (remaining > 0) this.arm(Math.min(this.timeoutMs, Math.ceil(remaining)), earliest);
    else this.onTimeout();
  };
}
