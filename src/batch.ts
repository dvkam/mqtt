import { FifoQueue } from './fifoQueue.js';
import { MqttError } from './mqttError.js';
import type { MessageHandler, ReceivedMessage } from './session.js';
import { checkOptionNames } from './util/knownOptions.js';

/** The limits of `batch`, which reads them once. */
export interface BatchOptions {
  /** The most messages that one call of the handler gets, an integer from 1 to 65,535. */
  readonly maxItems: number;
  /**
   * How long the oldest message may wait for more, in milliseconds, an integer from 0 to 2,147,483,647. Defaults to 0.
   * With 0 a batch takes the messages that are there, so a single message does not wait for a timer.
   */
  readonly maxWaitMs?: number;
  /**
   * The most messages of every QoS that may wait for their batch to start, an integer from `maxItems` to 2,147,483,647.
   * One more ends the session with `ERR_MQTT_RECEIVE_LIMIT`. Defaults to 16,384, or to `maxItems` when that is more.
   */
  readonly maxWaitingItems?: number;
}

/** Receives the messages of one batch in arrival order. It may change the messages and their bytes. */
export type BatchHandler<Bytes extends Uint8Array = Uint8Array> =
  | ((this: void, messages: readonly ReceivedMessage<Bytes>[]) => void)
  | ((this: void, messages: readonly ReceivedMessage<Bytes>[]) => Promise<void>);

interface Batch<Bytes extends Uint8Array> {
  readonly messages: ReceivedMessage<Bytes>[];
  readonly outcome: PromiseWithResolvers<void>;
  /** Whether its wait is over. It still takes messages until it starts. */
  due: boolean;
  timer: ReturnType<typeof setTimeout> | undefined;
}

function limit(name: string, value: number, least: number, most: number): number {
  if (Number.isInteger(value) && value >= least && value <= most) return value;
  throw new MqttError(
    'ERR_MQTT_INVALID_ARGUMENT',
    'MQTT batch ' + name + ' must be an integer from ' + String(least) + ' to ' + String(most),
  );
}

/**
 * Make a message handler that hands over several messages at once, for example to store them in one transaction. The client
 * acknowledges the messages of a batch after `handler` returned or its promise fulfilled. Set `delivery: parallel(n)` too.
 * Without it the client delivers one QoS 1 or QoS 2 message at a time, so each of these gets a batch of its own.
 *
 * One batch runs at a time, and the next ones fill in the meantime, so batches run in arrival order. When `handler` throws
 * or rejects, the waiting batches fail with the same error, and the client acknowledges none of their messages.
 *
 * Every use of the returned handler shares one queue, also after a reconnect. Call `batch` once for each queue you need.
 */
export function batch<Bytes extends Uint8Array = Uint8Array>(
  options: BatchOptions,
  handler: BatchHandler<Bytes>,
): MessageHandler<Bytes> {
  const { maxItems: items, maxWaitMs: wait, maxWaitingItems: waiting, ...rest } = options;
  checkOptionNames(rest, 'batch');
  const maxItems = limit('maxItems', items, 1, 65_535);
  const maxWaitMs = limit('maxWaitMs', wait ?? 0, 0, 2_147_483_647);
  const maxWaitingItems = limit('maxWaitingItems', waiting ?? Math.max(16_384, maxItems), maxItems, 2_147_483_647);
  if (typeof handler !== 'function') throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT batch handler must be a function');
  const full = new FifoQueue<Batch<Bytes>>();
  // The one batch that can take another message. It is younger than every full one.
  let filling: Batch<Bytes> | undefined;
  let waitingItems = 0;
  let running = false;
  // The batch that failed in this turn. Its session ends some microtasks later. Before that, an earlier batch that
  // succeeded can still free places in the delivery queue for later messages, and those must fail too.
  let failed: Batch<Bytes> | undefined;

  function take(): Batch<Bytes> | undefined {
    const next = full.shift() ?? (filling?.due === true ? filling : undefined);
    if (next === filling) filling = undefined;
    waitingItems -= next?.messages.length ?? 0;
    return next;
  }

  /** A later batch must not take effect before the client got the messages of the failed one again. */
  function failWaiting(error: unknown): void {
    setTimeout(() => {
      failed = undefined;
    }, 0);
    for (let next = full.shift(); next !== undefined; next = full.shift()) next.outcome.reject(error);
    clearTimeout(filling?.timer);
    filling?.outcome.reject(error);
    filling = undefined;
    waitingItems = 0;
  }

  async function run(): Promise<void> {
    if (running) return;
    running = true;
    // The rest of the chunk arrives first, so a handler that throws at once fails it too.
    await Promise.resolve();
    for (let next = take(); next !== undefined; next = take()) {
      try {
        await handler(next.messages);
        next.outcome.resolve();
      } catch (error) {
        failed = next;
        next.outcome.reject(error);
        failWaiting(error);
      }
    }
    running = false;
  }

  function open(): Batch<Bytes> {
    const opened: Batch<Bytes> = { messages: [], outcome: Promise.withResolvers(), due: maxWaitMs === 0, timer: undefined };
    if (opened.due) void run();
    else
      opened.timer = setTimeout(() => {
        opened.due = true;
        void run();
      }, maxWaitMs);
    return opened;
  }

  const collect: MessageHandler<Bytes> = async (message) => {
    if (failed !== undefined) return failed.outcome.promise;
    // The Receive Maximum does not bound this queue. QoS 0 has none, and a batch that hangs outlives its connection.
    if (waitingItems >= maxWaitingItems)
      throw new MqttError('ERR_MQTT_RECEIVE_LIMIT', 'Too many MQTT messages wait for the batch handler');
    const target = (filling ??= open());
    target.messages.push(message);
    waitingItems++;
    if (target.messages.length >= maxItems) {
      clearTimeout(target.timer);
      full.push(target);
      filling = undefined;
      void run();
    }
    return target.outcome.promise;
  };
  return collect;
}
