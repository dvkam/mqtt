import { isMqttError, MqttError } from './mqttError.js';
import { recordNativeBudgetFailure } from './nativeWriteBudget.js';

interface DelayedWrite {
  next?: DelayedWrite;
  readonly size: number;
  readonly attempt: object;
  readonly write: () => void;
  readonly reject: (error: Readonly<Error>) => void;
}

/** One drain listener per connection. A writer without a drain event gets a timer only while a publication waits. */
export class NativeDrain {
  private readonly fits: (size: number) => boolean;
  private readonly listen: ((wake: () => void) => () => void) | undefined;
  private unlisten?: () => void;
  private timer?: ReturnType<typeof setTimeout>;
  private registering = false;
  private scheduled = false;
  private waiting?: () => void;
  private first?: DelayedWrite;
  private last?: DelayedWrite;
  private stopped?: Error;

  constructor(fits: (size: number) => boolean, listen?: (wake: () => void) => () => void) {
    this.fits = fits;
    this.listen = listen;
  }

  get busy(): boolean {
    return this.first !== undefined;
  }

  ready(size: number): boolean {
    return this.fits(size) && !this.busy;
  }

  watch(wake: (() => void) | undefined): void {
    this.waiting = wake;
    this.observe();
  }

  /**
   * An admitted publication can wait for broker quota, resends or a durable commit. The native queue can fill in
   * between. Keep its original reservation and submit the write once, after checking the budget again.
   */
  async defer(size: number, attempt: object, write: () => Promise<void>): Promise<void> {
    if (this.stopped) throw this.stopped;
    return new Promise<void>((resolve, reject) => {
      const delayed: DelayedWrite = {
        size,
        attempt,
        write: () => {
          resolve(write());
        },
        reject,
      };
      if (this.last === undefined) this.first = delayed;
      else this.last.next = delayed;
      this.last = delayed;
      this.observe();
    });
  }

  stop(error: Readonly<Error>): void {
    this.stopped ??= error;
    for (let delayed = this.first; delayed !== undefined; delayed = delayed.next) delayed.reject(error);
    this.first = undefined;
    this.last = undefined;
    this.watch(undefined);
  }

  private observe(): void {
    if (this.registering) return;
    if (this.waiting === undefined && this.first === undefined) {
      const unlisten = this.unlisten;
      this.unlisten = undefined;
      try {
        unlisten?.();
      } catch {
        // A broken adapter cannot prevent the session from rejecting the other callers.
      }
      clearTimeout(this.timer);
      this.timer = undefined;
      return;
    }
    if (this.unlisten !== undefined || this.timer !== undefined) return;
    this.registering = true;
    try {
      this.unlisten = this.listen?.(this.notify);
    } catch {
      // If the optional hook is unavailable, the counter is still authoritative.
    }
    this.registering = false;
    // The writer can cancel the last waiter or drain between the counter read and registration.
    if (this.waiting === undefined && this.first === undefined) this.observe();
    else if (this.unlisten === undefined) this.timer = setTimeout(this.checkDrain, 10);
    else this.notify();
  }

  // The writer can notify inside its own write and can report several completions in one turn.
  private readonly notify = (): void => {
    if (this.scheduled) return;
    this.scheduled = true;
    queueMicrotask(this.checkDrain);
  };

  private readonly checkDrain = this.drain.bind(this);

  private drain(): void {
    this.scheduled = false;
    clearTimeout(this.timer);
    this.timer = undefined;
    while (this.first !== undefined) {
      const delayed = this.first;
      let invalid: Error | undefined;
      try {
        if (!this.fits(delayed.size)) break;
      } catch (reason) {
        invalid = reason instanceof Error ? reason : new MqttError('ERR_MQTT_TRANSPORT', 'MQTT drain failed');
      }
      if (this.stopped) return;
      // A writer can end the session from inside write. From here on, only the writer releases these bytes.
      this.first = delayed.next;
      if (this.first === undefined) this.last = undefined;
      if (invalid) {
        const error = isMqttError(invalid, 'ERR_MQTT_CAPACITY') ? recordNativeBudgetFailure(delayed.attempt, invalid) : invalid;
        delayed.reject(error);
      } else delayed.write();
    }
    this.waiting?.();
    this.observe();
  }
}
