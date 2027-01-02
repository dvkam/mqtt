import { MqttError } from './mqttError.js';
import type { ClientSession, SubscribeOptions, SubscribeOutcome } from './session.js';
import { checkOptionNames, optionalOptions } from './util/knownOptions.js';
import type { UserProperty } from './wireProperties.js';

/** The SUBACK of one SUBSCRIBE with several filters, with a reason code for each filter in their order. */
export type BatchAnswer = Readonly<{
  reasonCodes: readonly number[];
  reasonString?: string | undefined;
  userProperties?: readonly UserProperty[] | undefined;
}>;

/**
 * Whether `error` is the refusal of one filter that leaves the session usable. The check reads the fields instead of the
 * class, because a session from another copy of the package rejects with the MqttError class of that copy. A fatal
 * refusal ended the session, so it rejects the call.
 */
function isRefusal(error: unknown): error is MqttError {
  return (
    error instanceof Error && 'code' in error && error.code === 'ERR_MQTT_REFUSED' && 'fatal' in error && error.fatal === false
  );
}

/** The part of a built-in client that sends one SUBSCRIBE for several filters. */
type Batch = Readonly<{
  changeSubscription: (
    topics: readonly string[],
    command: 'subscribe',
    options: Readonly<Omit<SubscribeOptions, 'onMessage'>>,
    batch: true,
  ) => Promise<BatchAnswer>;
}>;

/**
 * The one-SUBSCRIBE form of each built-in session, keyed by the session's own `subscribe` function. A wrapper that
 * replaces `subscribe` therefore gets one call of its own function for each filter. A copy that keeps the function keeps
 * the batch.
 */
export const subscriptionBatches = new WeakMap<object, Batch>();

/**
 * Subscribe to several topic filters with the same options and get one outcome for each, in the order of `topics`. A
 * filter that the broker refused has the nonfatal `ERR_MQTT_REFUSED` error that `subscribe()` rejects with. Any other error
 * rejects the call, with the error of the first filter in `topics` that failed, and the broker can then have subscribed some of
 * the filters.
 *
 * Without `onMessage` a built-in session sends one SUBSCRIBE that carries every filter. Otherwise, and for a session of
 * your own, the call makes one `subscribe()` call for each filter, as separate calls would.
 */
export async function subscribeMany<Bytes extends Uint8Array>(
  session: Readonly<ClientSession<Bytes>>,
  topics: readonly string[],
  // The session alone sets `Bytes`. A handler that needs a Buffer then cannot widen it past what the session hands out.
  options?: Readonly<SubscribeOptions<NoInfer<Bytes>>>,
): Promise<SubscribeOutcome[]> {
  // A JavaScript caller can pass a string, whose spread would subscribe to each of its characters.
  const list: unknown = topics;
  if (!Array.isArray(list)) throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT topic filters must be an array');
  // The caller's array can change while the call waits, and the outcomes must name the filters that were sent.
  const filters: readonly string[] = [...topics];
  // The second would replace the first (MQTT 5 section 3.8.4), and its outcome would say nothing about the first.
  if (new Set(filters).size !== filters.length) throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Duplicate MQTT topic filter');
  // Each option is read once, in the order of `subscribe()`, so that every filter gets the same values.
  const { onMessage, noLocal, retainAsPublished, retainHandling, qos, ...rest } = optionalOptions(options, 'subscribe');
  checkOptionNames(rest, 'subscribe');
  const captured: SubscribeOptions<Bytes> = {};
  if (noLocal !== undefined) captured.noLocal = noLocal;
  if (retainAsPublished !== undefined) captured.retainAsPublished = retainAsPublished;
  if (retainHandling !== undefined) captured.retainHandling = retainHandling;
  if (qos !== undefined) captured.qos = qos;
  const batch = onMessage === undefined && filters.length > 0 ? subscriptionBatches.get(session.subscribe) : undefined;
  if (batch !== undefined) {
    // The outcomes are built here, so that an application without subscribeMany() does not carry this code.
    const { reasonCodes, reasonString, userProperties } = await batch.changeSubscription(filters, 'subscribe', captured, true);
    const details = {
      ...(reasonString === undefined ? {} : { reasonString }),
      ...(userProperties === undefined ? {} : { userProperties }),
    };
    return filters.map((topic, index): SubscribeOutcome => {
      const reasonCode = reasonCodes[index];
      // The session already ended for a grant above the requested QoS, so a code up to 2 is a grant.
      if (reasonCode === 0 || reasonCode === 1 || reasonCode === 2)
        return { topic, result: { grantedQos: reasonCode, reasonCode, ...details } };
      return {
        topic,
        error: new MqttError('ERR_MQTT_REFUSED', 'MQTT acknowledgment refused', {
          fatal: false,
          reasonCode,
          reasonString,
          userProperties,
        }),
      };
    });
  }
  if (onMessage !== undefined) captured.onMessage = onMessage;
  const settled = await Promise.all(
    filters.map(async (topic) => {
      try {
        return { topic, result: await session.subscribe(topic, captured) };
      } catch (error) {
        return { topic, error };
      }
    }),
  );
  const outcomes: SubscribeOutcome[] = [];
  for (const outcome of settled) {
    if (outcome.result !== undefined) outcomes.push({ topic: outcome.topic, result: outcome.result });
    else if (isRefusal(outcome.error)) outcomes.push({ topic: outcome.topic, error: outcome.error });
    else throw outcome.error;
  }
  return outcomes;
}
