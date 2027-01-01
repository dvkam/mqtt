import { MqttError } from './mqttError.js';
import type { MessageHandler, ReceivedMessage } from './session.js';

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

/** The most messages with a count. A retained message that failed and never comes back would otherwise keep its entry. */
const maxRemembered = 1024;

/**
 * Make a message handler that gives up on a message after `maxFailures` failures of `handler`, so one message that always
 * fails cannot end every connection. Until then a failure ends the session as it does without this function, and the
 * broker sends the message again when a later connection resumes the session.
 *
 * A QoS 1 or QoS 2 message is the same one when it arrives again with its Packet Identifier, its topic and the DUP flag.
 * A retained message is counted by its topic, because the broker sends it as a new PUBLISH for each new subscription. A QoS 0
 * message that is not retained never comes back, so its failures are not counted.
 *
 * The counts live in memory and start again with a new process. Call `limitFailures` once for each client and handler.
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
  // Only messages that failed and have not succeeded since are here, the latest failure last.
  const failed = new Map<number | string, Readonly<{ topic: string; failures: number }>>();

  const limited: MessageHandler<Bytes> = async (message) => {
    // The handler may change the message, so read it first.
    const { topic, retain, dup, messageId } = message;
    const key = retain ? topic : messageId;
    try {
      await handler(message);
    } catch (error) {
      if (key === undefined) throw error;
      const earlier = failed.get(key);
      const failures = ((retain || dup) && earlier?.topic === topic ? earlier.failures : 0) + 1;
      failed.delete(key);
      failed.set(key, { topic, failures });
      if (failed.size > maxRemembered) {
        const [oldest] = failed.keys();
        if (oldest !== undefined) failed.delete(oldest);
      }
      if (failures < maxFailures) throw error;
      await onGiveUp(message, error, failures);
    }
    if (key !== undefined) failed.delete(key);
  };
  return limited;
}
