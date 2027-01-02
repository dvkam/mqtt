import { batchHandlers } from './batchHandlers.js';
import { MqttError } from './mqttError.js';
import type { MessageHandler, ReceivedMessage } from './session.js';
import type { ReadonlyBytes } from './util/bytes.js';

/** When `limitFailures` gives up on a message, and what it does with it. */
export interface FailureLimitOptions<Bytes extends Uint8Array = Uint8Array> {
  /** How often the handler may fail for one message, an integer from 1 to 65,535. With 1 there is no second attempt. */
  readonly maxFailures: number;
  /**
   * Takes the message after its last allowed failure, for example to store it for inspection. `error` is what the handler threw, and
   * `failures` counts its failures for this message. The client acknowledges the message after the function returned or
   * its promise fulfilled. When it throws or rejects, the session ends and the broker can send the message again. The
   * next failure of the handler then calls it once more.
   */
  readonly onGiveUp: (this: void, message: ReceivedMessage<Bytes>, error: unknown, failures: number) => void | Promise<void>;
}

/** The most messages with a count, as many as there are Packet Identifiers. With fewer, one receive window could evict every count. */
const maxRemembered = 65_535;

/** One message and its failures. Every delivery of the message shares it, so each delivery changes only its own count. */
interface Failures {
  readonly topic: string;
  readonly content: number;
  count: number;
  /** The deliveries whose handler has not ended. The record stays until the last one, because each can still fail. */
  running: number;
  /** Another message has taken the key, or the count was evicted. A late failure must not bring it back. */
  replaced: boolean;
}

/**
 * Make a message handler that gives up on a message after `maxFailures` failures of `handler`, so one message that always
 * fails cannot end every connection. Until then a failure ends the session as it does without this function, and the
 * broker sends the message again when a later connection resumes the session.
 *
 * A QoS 1 or QoS 2 message is the same one when it arrives again with its Packet Identifier, the DUP flag, its topic and
 * its payload. A retained message is counted by its topic, because the broker sends it as a new PUBLISH for each new
 * subscription. A QoS 0 message that is not retained never comes back, so its failures are not counted.
 *
 * The function reads the whole payload once before each call of `handler` for a QoS 1 or QoS 2 message that is not
 * retained, so the handler can change or transfer the bytes.
 *
 * The counts live in memory and start again with a new process. Call `limitFailures` once for each client and handler.
 * A handler that `batch` made throws `ERR_MQTT_INVALID_ARGUMENT`, because its error stands for other messages too.
 */
export function limitFailures<Bytes extends Uint8Array = Uint8Array>(
  options: FailureLimitOptions<Bytes>,
  handler: MessageHandler<Bytes>,
): MessageHandler<Bytes> {
  const { maxFailures, onGiveUp } = options;
  if (!Number.isInteger(maxFailures) || maxFailures < 1 || maxFailures > 65_535)
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT maxFailures must be an integer from 1 to 65535');
  if (typeof onGiveUp !== 'function') throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT onGiveUp must be a function');
  if (typeof handler !== 'function') throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT message handler must be a function');
  if (batchHandlers.has(handler))
    throw new MqttError(
      'ERR_MQTT_INVALID_ARGUMENT',
      'limitFailures cannot wrap batch. Catch the error of a message in the batch handler',
    );
  // Messages whose handler runs, and messages that failed and have not succeeded since. The latest failure is last.
  const remembered = new Map<number | string, Failures>();
  const forget = (key: number | string): void => {
    const record = remembered.get(key);
    if (record === undefined) return;
    record.replaced = true;
    remembered.delete(key);
  };
  const forgetOldest = (): void => {
    for (const key of remembered.keys()) {
      forget(key);
      return;
    }
  };

  const limited: MessageHandler<Bytes> = async (message) => {
    const { topic, payload, retain, dup, messageId } = message;
    const key = retain ? topic : messageId;
    if (key === undefined) {
      await handler(message);
      return;
    }
    // A broker that lost its session can use the identifier again and lose the first PUBLISH with the connection, so DUP
    // alone does not prove that it is the same message. The handler can change or transfer the bytes, so read them first.
    const content = retain ? 0 : checksum(payload);
    // A retained message counts by its topic, but it has also taken the identifier from an earlier message.
    if (retain && messageId !== undefined) forget(messageId);
    const earlier = remembered.get(key);
    let record: Failures;
    if (earlier !== undefined && (retain || (dup && earlier.topic === topic && earlier.content === content))) record = earlier;
    else {
      forget(key);
      record = { topic, content, count: 0, running: 0, replaced: false };
      remembered.set(key, record);
      if (remembered.size > maxRemembered) forgetOldest();
    }
    record.running++;
    try {
      try {
        await handler(message);
      } catch (error) {
        const failures = ++record.count;
        if (!record.replaced) {
          remembered.delete(key);
          remembered.set(key, record);
        }
        if (failures < maxFailures) throw error;
        await onGiveUp(message, error, failures);
      }
      record.count = 0;
    } finally {
      record.running--;
      if (record.count === 0 && record.running === 0 && !record.replaced) remembered.delete(key);
    }
  };
  return limited;
}

/** FNV-1a, so a count does not keep the payload in memory. */
function checksum(payload: ReadonlyBytes): number {
  let hash = 0x811c9dc5;
  // Every counted message pays for this loop. Iterating the array with `for...of` takes two to three times as long.
  for (let index = 0; index < payload.length; index++) hash = Math.imul(hash ^ (payload[index] ?? 0), 0x01000193);
  return hash;
}
