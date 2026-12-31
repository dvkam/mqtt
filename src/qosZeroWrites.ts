import type { PublicationAdmission } from './publicationAdmission.js';

interface PendingWrite {
  readonly expiry: number;
  budget: number;
  readonly resolve: () => void;
  readonly reject: (reason: unknown) => void;
  previous: PendingWrite | undefined;
  next: PendingWrite | undefined;
  settled: boolean;
}

interface WriteTimer {
  readonly expiry: number;
  handle: ReturnType<typeof setTimeout> | number | undefined;
  wake: ((expiry: number) => void) | undefined;
}

function ignore(): void {}

// Synchronous capture for `new Promise(capture)` so `run` allocates no wrapper object or executor closure.
let capturedResolve: () => void = ignore;
let capturedReject: (reason: unknown) => void = ignore;
function capture(resolve: () => void, reject: (reason: unknown) => void): void {
  capturedResolve = resolve;
  capturedReject = reject;
}

/** Keep one deadline timer for the session's QoS 0 writes. Each write retains its own expiry. */
export class QosZeroWrites<Item> {
  // The writes in the order they started, which is also their deadline order. Links cost less per write than a Map entry.
  #first?: PendingWrite;
  #last?: PendingWrite;
  #solo?: PendingWrite;
  readonly #timeoutMs: number;
  readonly #onTimeout: () => void;
  readonly #send: (item: Item) => Promise<void>;
  readonly #publications: Pick<PublicationAdmission, 'release'>;
  #timer?: WriteTimer;
  #stopped?: Error;
  /** Whether a write completed since the last Keep Alive check, which clears it. */
  wrote = false;

  constructor(
    timeoutMs: number,
    onTimeout: () => void,
    send: (item: Item) => Promise<void>,
    publications: Pick<PublicationAdmission, 'release'>,
  ) {
    this.#timeoutMs = timeoutMs;
    this.#onTimeout = onTimeout;
    this.#send = send;
    this.#publications = publications;
  }

  readonly #soloDone = (): void => {
    const pending = this.#solo;
    this.#solo = undefined;
    if (pending !== undefined) this.#done(pending);
  };

  readonly #soloFail = (reason: unknown): void => {
    const pending = this.#solo;
    this.#solo = undefined;
    if (pending !== undefined) this.#fail(pending, reason);
  };

  // oxlint-disable-next-line typescript/promise-function-async -- Removing this suppression would cost performance, because an async method would allocate a second promise around this one for every QoS 0 publish. docs/measurements.md#fewer-objects-per-publish records the cost.
  run(item: Item, budget: number): Promise<void> {
    if (this.#stopped) {
      this.#publications.release(budget);
      return Promise.reject(this.#stopped);
    }
    const promise = new Promise<void>(capture);
    const resolve = capturedResolve;
    const reject = capturedReject;
    capturedResolve = ignore;
    capturedReject = ignore;
    const last = this.#last;
    const timer = this.#timer;
    const expiry = performance.now() + this.#timeoutMs;
    const pending: PendingWrite = {
      expiry,
      budget,
      resolve,
      reject,
      previous: last,
      next: undefined,
      settled: false,
    };
    if (last === undefined) this.#first = pending;
    else last.next = pending;
    this.#last = pending;
    if (timer?.handle === undefined) this.#arm(this.#timeoutMs, expiry);
    else if (last === undefined) {
      timer.wake = this.#wake;
      if (typeof timer.handle === 'object') timer.handle.ref();
    }
    const useSolo = this.#solo === undefined;
    if (useSolo) this.#solo = pending;
    let sent: Promise<void>;
    try {
      sent = this.#send(item);
    } catch (reason) {
      if (this.#solo === pending) this.#solo = undefined;
      this.#fail(pending, reason);
      return promise;
    }
    if (useSolo) void sent.then(this.#soloDone, this.#soloFail);
    else
      void sent.then(
        () => {
          this.#done(pending);
        },
        (reason: unknown) => {
          this.#fail(pending, reason);
        },
      );
    return promise;
  }

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. This method mutates `pending` via `#settle` to avoid allocating per-write closures for every QoS 0 publish.
  #done(pending: PendingWrite): void {
    this.wrote = true;
    if (this.#settle(pending)) pending.resolve();
  }

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. This method mutates `pending` via `#settle` to avoid allocating per-write closures for every QoS 0 publish.
  #fail(pending: PendingWrite, reason: unknown): void {
    if (this.#settle(pending)) pending.reject(reason);
  }

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. This method writes `pending`. A per-write settle closure would allocate another closure and context for every QoS 0 publish.
  #settle(pending: PendingWrite): boolean {
    if (this.#first !== undefined && this.#first.expiry <= performance.now()) this.#onTimeout();
    const { budget } = pending;
    if (budget > 0) {
      pending.budget = 0;
      this.#publications.release(budget);
    }
    if (pending.settled) return false;
    pending.settled = true;
    const { previous, next } = pending;
    if (previous === undefined) this.#first = next;
    else previous.next = next;
    if (next === undefined) this.#last = previous;
    else next.previous = previous;
    if (this.#first === undefined && this.#timer !== undefined) {
      // An idle timer can be reused. Drop the session reference and let an idle Node process exit.
      this.#timer.wake = undefined;
      if (typeof this.#timer.handle === 'object') this.#timer.handle.unref();
    }
    return true;
  }

  retire(reason: Readonly<Error>): void {
    if (this.#stopped) return;
    this.#stopped = reason;
    clearTimeout(this.#timer?.handle);
    this.#timer = undefined;
    for (let pending = this.#first; pending !== undefined; pending = pending.next) {
      pending.settled = true;
      pending.reject(reason);
    }
    this.#first = undefined;
    this.#last = undefined;
  }

  #arm(delay: number, expiry: number): void {
    const timer: WriteTimer = { expiry, handle: undefined, wake: this.#wake };
    // The callback reads only `timer`, so a pending idle timer keeps no reference to this object.
    timer.handle = setTimeout(() => {
      const wake = timer.wake;
      timer.handle = undefined;
      timer.wake = undefined;
      wake?.(timer.expiry);
    }, delay);
    this.#timer = timer;
  }

  readonly #wake = (expiry: number): void => {
    this.#timer = undefined;
    // Every write has the same budget, so insertion order is deadline order.
    const earliest = this.#first?.expiry;
    if (earliest === undefined) return;
    const remaining = earliest - Math.max(expiry, performance.now());
    if (remaining > 0) this.#arm(Math.min(this.#timeoutMs, Math.ceil(remaining)), earliest);
    else this.#onTimeout();
  };
}
