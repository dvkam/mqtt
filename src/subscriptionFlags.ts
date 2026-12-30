import type { MqttError } from './mqttError.js';
import type { SubscribeResult } from './session.js';

/** Per-filter outcomes attached to a non-fatal refusal from `subscribeMany` for reconnect restoration. */
export type BatchSubscribeOutcome = Readonly<{ result: SubscribeResult } | { error: MqttError }>;

/** Internal map from a partial `subscribeMany` refusal to its per-filter outcomes. */
export const batchSubscribeOutcomes = new WeakMap<Error, readonly BatchSubscribeOutcome[]>();

/** The options of a SUBSCRIBE beside its QoS (MQTT 5 section 3.8.3.1). */
export interface SubscriptionFlags {
  /** The broker does not send back what this client publishes itself. Not for a shared subscription. Defaults to false. */
  noLocal?: boolean;
  /**
   * The broker keeps the `retain` flag as the publisher set it. Without this, `retain` is true only for a stored message
   * that the broker sends because of the SUBSCRIBE. Defaults to false.
   */
  retainAsPublished?: boolean;
  /**
   * When the broker sends the retained messages that match the filter. 0 sends them for every SUBSCRIBE, 1 only when the
   * subscription did not exist, and 2 never. Defaults to 0.
   */
  retainHandling?: 0 | 1 | 2;
}

/** Why `flags` do not fit a SUBSCRIBE for `filter`, or undefined when they do. */
export function subscriptionFlagsProblem(
  filter: string,
  { noLocal, retainAsPublished, retainHandling }: Readonly<Partial<Record<keyof SubscriptionFlags, unknown>>>,
): string | undefined {
  if (noLocal !== undefined && typeof noLocal !== 'boolean') return 'MQTT subscription noLocal must be a boolean';
  if (retainAsPublished !== undefined && typeof retainAsPublished !== 'boolean')
    return 'MQTT subscription retainAsPublished must be a boolean';
  if (retainHandling !== undefined && retainHandling !== 0 && retainHandling !== 1 && retainHandling !== 2)
    return 'MQTT subscription retainHandling must be 0, 1 or 2';
  // MQTT-3.8.3-4
  if (noLocal === true && filter.startsWith('$share/')) return 'A shared MQTT subscription cannot set noLocal';
  return undefined;
}
