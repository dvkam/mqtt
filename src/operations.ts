/** Whose deadline governs an operation. The drain deadline and the DISCONNECT write take over from some during shutdown. */
export type DeadlineOwner = 'operation' | 'inbound-publish' | 'outbound-publish' | 'auto-ping';

interface Operation {
  readonly owner: DeadlineOwner;
  /** When the operation times out. Infinity once its time passed and `expired` let it continue. */
  expiry: number;
  readonly reject: (reason: unknown) => void;
  previous: Operation | undefined;
  next: Operation | undefined;
  settled: boolean;
}

interface IdleTimer {
  handle?: ReturnType<typeof setTimeout> | number;
  wake?: () => void;
}

/** Run the session's operations under one deadline timer. Each operation keeps its own expiry. */
export class Operations {
  // The operations in the order they started, which is also their deadline order. Links cost less than a Set entry.
  private first?: Operation;
  private last?: Operation;
  private readonly timeoutMs: number;
  private readonly expired: (owner: DeadlineOwner) => void;
  private timer: IdleTimer = {};
  private stopped?: Error;

  /** `expired` ends the session through `retire`, or returns without that when the operation may take longer. */
  constructor(timeoutMs: number, expired: (owner: DeadlineOwner) => void) {
    this.timeoutMs = timeoutMs;
    this.expired = expired;
  }

  /** Only an operation that runs alone, such as CONNECT, may take another `timeoutMs`, because the order is by deadline. */
  // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async method allocates a second promise and a suspended call for every QoS 1 and QoS 2 message. docs/measurements.md#fewer-objects-per-publish records the cost.
  run<Result>(start: () => Promise<Result>, owner: DeadlineOwner = 'operation', timeoutMs = this.timeoutMs): Promise<Result> {
    if (this.stopped) return Promise.reject(this.stopped);
    const { promise, resolve, reject } = Promise.withResolvers<Result>();
    const { last } = this;
    const expiry = performance.now() + timeoutMs;
    const operation: Operation = { owner, expiry, reject, previous: last, next: undefined, settled: false };
    this.watch(timeoutMs);
    if (last === undefined) this.first = operation;
    else last.next = operation;
    this.last = operation;
    const settle = (): void => {
      if (operation.settled) return;
      operation.settled = true;
      const { previous, next } = operation;
      if (previous === undefined) this.first = next;
      else previous.next = next;
      if (next === undefined) this.last = previous;
      else next.previous = previous;
      if (this.first === undefined) this.rest();
    };
    const failed = (reason: unknown): void => {
      settle();
      reject(reason);
    };
    try {
      start().then((result) => {
        settle();
        resolve(result);
      }, failed);
    } catch (reason) {
      failed(reason);
    }
    return promise;
  }

  retire(reason: Readonly<Error>): void {
    if (this.stopped) return;
    this.stopped = reason;
    clearTimeout(this.timer.handle);
    this.timer = {};
    for (let operation = this.first; operation !== undefined; operation = operation.next) {
      operation.settled = true;
      operation.reject(reason);
    }
    this.first = undefined;
    this.last = undefined;
  }

  /** Have the timer run while an operation is pending. It never sleeps past `timeoutMs`, so a later operation can join. */
  private watch(timeoutMs: number): void {
    const { timer } = this;
    if (timer.handle === undefined) this.arm(Math.min(timeoutMs, this.timeoutMs));
    else if (this.first === undefined) {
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
    for (let operation = this.first; operation !== undefined; operation = operation.next) {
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
