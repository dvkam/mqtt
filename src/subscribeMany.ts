import { MqttError } from './mqttError.js';
import type { ClientSession, SubscribeOptions, SubscribeOutcome } from './session.js';

/**
 * Subscribe to several topic filters with the same options and get one outcome for each, in the order of `topics`. A
 * refused filter has the `error` that `subscribe()` would reject with. The call rejects when the whole request fails,
 * such as for an invalid filter, a full limit or an ended session.
 *
 * A session that has no `subscribeMany` method, such as a wrapper of your own, gets one `subscribe()` call for each
 * filter. Then each error that leaves the session usable becomes the outcome of its filter.
 */
export async function subscribeMany<Bytes extends Uint8Array>(
  session: Readonly<ClientSession<Bytes>>,
  topics: readonly string[],
  // The session alone sets `Bytes`. A handler that needs a Buffer then cannot widen it past what the session hands out.
  options?: Readonly<SubscribeOptions<NoInfer<Bytes>>>,
): Promise<SubscribeOutcome[]> {
  if (session.subscribeMany !== undefined) return session.subscribeMany(topics, options);
  return Promise.all(
    topics.map(async (topic): Promise<SubscribeOutcome> => {
      try {
        return { topic, result: await session.subscribe(topic, options) };
      } catch (error) {
        // A failure that ended the session, or one of another kind, rejects the call, as `subscribe()` would.
        if (!(error instanceof MqttError) || error.fatal) throw error;
        return { topic, error };
      }
    }),
  );
}
