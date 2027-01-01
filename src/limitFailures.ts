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

/**
 * Make a message handler that gives up on a message after `maxFailures` failures of `handler`, so one message that always
 * fails cannot end every connection. Until then a failure ends the session as it does without this function, and the
 * broker sends the message again when a later connection resumes the session.
 *
 * A QoS 1 or QoS 2 message is the same one when it arrives again with its Packet Identifier, the DUP flag, its topic and
 * its payload. A retained message is counted by its topic, because the broker sends it as a new PUBLISH for each new
 * subscription. A QoS 0 message that is not retained never comes back, so its failures are not counted.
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
  // Only messages that failed and have not succeeded since are here, the latest failure last.
  const failed = new Map<number | string, Readonly<{ content: number; failures: number }>>();

  const limited: MessageHandler<Bytes> = async (message) => {
    // The handler may change the message, so read it first.
    const { topic, payload, retain, dup, messageId } = message;
    const key = retain ? topic : messageId;
    if (key === undefined) {
      await handler(message);
      return;
    }
    // Without DUP the identifier belongs to a new message. An earlier delivery that fails later must not remove this count.
    if (!retain && !dup) failed.delete(key);
    // A broker that lost its session can use the identifier again and lose the first PUBLISH with the connection, so DUP
    // alone does not prove that it is the same message. A message without an earlier failure costs nothing here.
    let content = failed.has(key) ? checksum(topic, payload) : undefined;
    try {
      await handler(message);
    } catch (error) {
      content ??= checksum(topic, payload);
      const earlier = failed.get(key);
      const failures = (earlier !== undefined && (retain || earlier.content === content) ? earlier.failures : 0) + 1;
      failed.delete(key);
      failed.set(key, { content, failures });
      if (failed.size > maxRemembered) {
        const [oldest] = failed.keys();
        if (oldest !== undefined) failed.delete(oldest);
      }
      if (failures < maxFailures) throw error;
      await onGiveUp(message, error, failures);
    }
    failed.delete(key);
  };
  return limited;
}

/** FNV-1a over the topic and the payload, so a count does not keep the message in memory. */
function checksum(topic: string, payload: ReadonlyBytes): number {
  let hash = 0x811c9dc5;
  for (let index = 0; index < topic.length; index++) hash = Math.imul(hash ^ topic.charCodeAt(index), 0x01000193);
  for (const byte of payload) hash = Math.imul(hash ^ byte, 0x01000193);
  return hash;
}
