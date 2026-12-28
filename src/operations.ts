/** Whose deadline governs an operation. The drain deadline and the DISCONNECT write take over from some during shutdown. */
export type DeadlineOwner = 'operation' | 'inbound-publish' | 'outbound-publish' | 'auto-ping';

interface Operation {
  readonly owner: DeadlineOwner;
  /** When the operation times out. Infinity once its time passed and `expired` let it continue. */
  expiry: number;
  reject: (reason: Readonly<Error>) => void;
}

interface IdleTimer {
  handle?: ReturnType<typeof setTimeout> | number;
  wake?: () => void;
}

function ignore(): void {}

/** Run the session's operations under one deadline timer. Each operation keeps its own expiry. */
export class Operations {
  private readonly pending = new Set<Operation>();
  private readonly timeoutMs: number;
  private readonly expired: (owner: DeadlineOwner) => void;
  private timer: IdleTimer = {};
  private stopped?: Error;

  /** `expired` ends the session through `retire`, or returns without that when the operation may take longer. */
  constructor(timeoutMs: number, expired: (owner: DeadlineOwner) => void) {
    this.timeoutMs = timeoutMs;
    this.expired = expired;
  }

  async run<Result>(start: () => Promise<Result>, owner: DeadlineOwner = 'operation'): Promise<Result> {
    if (this.stopped) throw this.stopped;
    const operation: Operation = { owner, expiry: performance.now() + this.timeoutMs, reject: ignore };
    this.watch();
    this.pending.add(operation);
    try {
      return await new Promise<Result>((resolve, reject) => {
        operation.reject = reject;
        start().then(resolve, reject);
      });
    } finally {
      this.pending.delete(operation);
      if (this.pending.size === 0) this.rest();
    }
  }

  retire(reason: Readonly<Error>): void {
    if (this.stopped) return;
    this.stopped = reason;
    clearTimeout(this.timer.handle);
    this.timer = {};
    for (const operation of this.pending) operation.reject(reason);
  }

  /** Have the timer run while an operation is pending. */
  private watch(): void {
    const { timer } = this;
    if (timer.handle === undefined) this.arm(this.timeoutMs);
    else if (this.pending.size === 0) {
      timer.wake = this.wake;
      if (typeof timer.handle === 'object') timer.handle.ref();
    }
  }

  /** Keep the timer for the next operation. It drops the session reference and lets an idle Node process exit. */
  private rest(): void {
    const { timer } = this;
    timer.wake = undefined;
    if (typeof timer.handle === 'object') timer.handle.unref();
  }

  private arm(delay: number): void {
    const timer: IdleTimer = { wake: this.wake };
    // The callback reads only `timer`, so an idle timer keeps no reference to this object.
    timer.handle = setTimeout(() => {
      const { wake } = timer;
      timer.handle = undefined;
      timer.wake = undefined;
      wake?.();
    }, delay);
    this.timer = timer;
  }

  private readonly wake = (): void => {
    // Every operation has the same budget, so insertion order is deadline order.
    for (const operation of this.pending) {
      if (operation.expiry === Number.POSITIVE_INFINITY) continue;
      const remaining = operation.expiry - performance.now();
      if (remaining > 0) {
        this.arm(Math.min(this.timeoutMs, Math.ceil(remaining)));
        return;
      }
      operation.expiry = Number.POSITIVE_INFINITY;
      this.expired(operation.owner);
      if (this.stopped) return;
    }
  };
}
