import { MqttError } from './mqttError.js';
import type { PublishProperties } from './publication.js';
import type { ReconnectingClient } from './reconnect.js';
import type { ClientSession, MessageHandler, ReceivedMessage } from './session.js';
import { resolveTimeout } from './timeout.js';
import type { ReadonlyBytes } from './util/bytes.js';
import { checkOptionNames } from './util/knownOptions.js';
import { isAbortSignal } from './util/signal.js';
import { validateTopicName } from './util/validateTopic.js';

/** The properties of a request or a reply that the application can set. The helpers set the others. */
export type RequestProperties = Readonly<
  Pick<PublishProperties, 'contentType' | 'messageExpiryInterval' | 'payloadFormatIndicator' | 'userProperties'>
>;

/** The options of `createRequester`, which reads them once. */
export interface RequesterOptions {
  /**
   * The topic for the replies, without wildcards. Give each requester its own, and let the broker allow only this client to
   * read it. No other subscription of the client may use the same filter, because it would replace the handler.
   */
  readonly replyTopic: string;
  /** The most requests that wait for a reply at the same time, an integer from 1 to 65,535. Defaults to 32. */
  readonly maxPending?: number;
  /** The default of `timeoutMs` for each request. Defaults to 5,000. */
  readonly timeoutMs?: number;
}

/** The options of one request. */
export interface RequestOptions extends RequestProperties {
  /** The QoS of the request. Defaults to 1. */
  readonly qos?: 0 | 1 | 2;
  /** The limit for the connection, the subscription, the publication and the reply together, in milliseconds. */
  readonly timeoutMs?: number;
  /** Stops waiting. The request can already have reached the receiver. */
  readonly signal?: AbortSignal;
}

/** Sends requests and waits for their replies. `createRequester` creates it. */
export interface Requester<Bytes extends Uint8Array = Uint8Array> {
  /**
   * Publish `payload` and wait for one reply. It copies the payload before it returns. Without a reply in time it rejects
   * with `ERR_MQTT_NO_RESPONSE`, and the receiver may still have handled the request.
   */
  request(this: void, topic: string, payload: string | ReadonlyBytes, options?: RequestOptions): Promise<ReceivedMessage<Bytes>>;
}

/** What `respond` publishes with: a reconnecting client, a session, or the promise of `connect()`. */
export type ReplyClient<Bytes extends Uint8Array = Uint8Array> =
  | Readonly<ReconnectingClient<Bytes>>
  | Readonly<ClientSession<Bytes>>
  | Readonly<Promise<Readonly<ClientSession<Bytes>>>>;

type Source<Bytes extends Uint8Array> = Readonly<ClientSession<Bytes>> | Promise<Readonly<ClientSession<Bytes>>>;

interface Call<Bytes extends Uint8Array> {
  readonly send: (session: Readonly<ClientSession<Bytes>>) => void;
  readonly reply: (message: Readonly<ReceivedMessage<Bytes>>) => void;
  readonly fail: (error: unknown) => void;
}

const tokenBytes = 16;

const requestNames: Readonly<Record<keyof RequestOptions, 0>> = {
  qos: 0,
  timeoutMs: 0,
  signal: 0,
  contentType: 0,
  messageExpiryInterval: 0,
  payloadFormatIndicator: 0,
  userProperties: 0,
};

/** A string for the bytes, so that a Map compares their values. */
function tokenKey(token: ReadonlyBytes): string {
  return String.fromCharCode(...token);
}

function invalid(message: string): MqttError {
  return new MqttError('ERR_MQTT_INVALID_ARGUMENT', message);
}

function noResponse(message: string, reasonCode?: number): MqttError {
  return new MqttError('ERR_MQTT_NO_RESPONSE', message, { fatal: false, ...(reasonCode === undefined ? {} : { reasonCode }) });
}

/** Takes the listed fields only, because plain JavaScript can pass a property that the helper sets itself, or `retain`. */
function pickProperties(given: RequestProperties): PublishProperties {
  const { contentType, messageExpiryInterval, payloadFormatIndicator, userProperties } = given;
  return {
    ...(contentType === undefined ? {} : { contentType }),
    ...(messageExpiryInterval === undefined ? {} : { messageExpiryInterval }),
    ...(payloadFormatIndicator === undefined ? {} : { payloadFormatIndicator }),
    ...(userProperties === undefined ? {} : { userProperties: userProperties.map(([name, value]) => [name, value] as const) }),
  };
}

// The reply topics of each client. A second subscription to the same filter would take the replies of the first.
const replyTopics = new WeakMap<object, Set<string>>();

/**
 * Send requests over `client` and match each reply to its request. All requests share one subscription to `replyTopic`,
 * which the requester makes before the first request on each connection. Create it once for each client and reply topic.
 *
 * Throws `ERR_MQTT_INVALID_ARGUMENT` at once for an invalid option, and without `crypto.getRandomValues`, which React Native
 * does not have.
 */
export function createRequester<Bytes extends Uint8Array>(
  client: Readonly<ClientSession<Bytes>> | Readonly<ReconnectingClient<Bytes>>,
  options: RequesterOptions,
): Requester<Bytes> {
  const { replyTopic, maxPending = 32, timeoutMs: limit, ...rest } = options;
  checkOptionNames(rest, 'requester');
  const defaultTimeoutMs = resolveTimeout(limit ?? 5000);
  if (!validateTopicName(replyTopic) || replyTopic.startsWith('$share/')) throw invalid('Invalid MQTT reply topic');
  if (!Number.isInteger(maxPending) || maxPending < 1 || maxPending > 65_535)
    throw invalid('MQTT maxPending must be an integer from 1 to 65535');
  // Every request needs a token that nobody can guess, so a missing source must not show up at the first request only.
  if (typeof crypto === 'undefined' || typeof crypto.getRandomValues !== 'function')
    throw invalid('MQTT requests need crypto.getRandomValues');
  const taken = replyTopics.get(client) ?? new Set();
  if (taken.has(replyTopic)) throw invalid('This MQTT client already has a requester with the same reply topic');
  replyTopics.set(client, taken.add(replyTopic));

  let pending = 0;
  // The calls before their PUBLISH, and those after it by their Correlation Data.
  const queued = new Set<Call<Bytes>>();
  const sent = new Map<string, Call<Bytes>>();
  // The session or the promise of it that the requester uses, and the session itself once it receives replies.
  let source: Source<Bytes> | undefined;
  let ready: Readonly<ClientSession<Bytes>> | undefined;
  let preparing = false;

  /** The same value until the connection ends. A reconnecting client returns one promise for each session. */
  function current(): Source<Bytes> {
    return 'session' in client ? client.session() : client;
  }

  function isSameConnection(): boolean {
    const now = current();
    if (now === source) return true;
    // A stopped client returns a new rejected promise on each call, and nobody else handles this one.
    if (now instanceof Promise) now.catch(() => {});
    return false;
  }

  const onMessage: MessageHandler<Bytes> = (message) => {
    const { retain, responseTopic, correlationData } = message;
    // A reply never asks for a reply. A message with a Response Topic is a request that came to the wrong topic.
    if (retain || responseTopic !== undefined || correlationData?.length !== tokenBytes) return;
    sent.get(tokenKey(correlationData))?.reply(message);
  };

  /** Subscribe on the current connection and send what waits. A connection that ends meanwhile hands over to the next. */
  async function prepare(): Promise<void> {
    preparing = true;
    ready = undefined;
    try {
      for (;;) {
        source = current();
        const session = await source;
        // Every caller gave up while there was no connection.
        if (queued.size === 0) return;
        try {
          // QoS 0, so a reply does not wait behind a QoS 1 or QoS 2 handler that waits for it. The broker must not clear the
          // RETAIN flag, because a retained reply is always an old one.
          await session.subscribe(replyTopic, { qos: 0, retainHandling: 2, retainAsPublished: true, onMessage });
        } catch (error) {
          if (isSameConnection()) throw error;
          continue;
        }
        // The connection can end between the SUBACK and this line.
        if (!isSameConnection()) continue;
        ready = session;
        for (const call of queued) call.send(session);
        return;
      }
    } catch (error) {
      for (const call of queued) call.fail(error);
    } finally {
      preparing = false;
    }
  }

  async function request(
    topic: string,
    payload: string | ReadonlyBytes,
    given: RequestOptions = {},
  ): Promise<ReceivedMessage<Bytes>> {
    checkOptionNames(given, 'request', requestNames);
    const { qos = 1, signal } = given;
    const timeoutMs = given.timeoutMs === undefined ? defaultTimeoutMs : resolveTimeout(given.timeoutMs);
    if (!validateTopicName(topic) || topic === replyTopic) throw invalid('Invalid MQTT request topic');
    if (signal !== undefined && !isAbortSignal(signal)) throw invalid('MQTT request signal must be an AbortSignal');
    signal?.throwIfAborted();
    if (pending >= maxPending) throw new MqttError('ERR_MQTT_CAPACITY', 'Too many MQTT requests wait for a reply');
    const properties = pickProperties(given);
    // The PUBLISH can leave after this call has settled, so it must not use bytes that the caller owns again.
    const body = typeof payload === 'string' ? payload : new Uint8Array(payload);
    const outcome = Promise.withResolvers<ReceivedMessage<Bytes>>();
    const withdraw = new AbortController();
    const deadline = performance.now() + timeoutMs;
    // A listener of the caller can stop the event of its own signal, so this one listens to another.
    const observed = signal === undefined ? undefined : AbortSignal.any([signal]);
    const token = crypto.getRandomValues(new Uint8Array(tokenBytes));
    const key = tokenKey(token);

    const finish = (): boolean => {
      if (withdraw.signal.aborted) return false;
      withdraw.abort();
      pending--;
      queued.delete(call);
      sent.delete(key);
      clearTimeout(timer);
      observed?.removeEventListener('abort', onAbort);
      return true;
    };
    const expire = (): void => {
      call.fail(noResponse('No MQTT reply in time. The receiver can have handled the request.'));
    };
    // A busy event loop runs the timer late.
    const isLate = (): boolean => performance.now() >= deadline;
    const call: Call<Bytes> = {
      send(session) {
        if (isLate()) {
          expire();
          return;
        }
        queued.delete(call);
        sent.set(key, call);
        const messageExpiryInterval = Math.max(1, Math.ceil((deadline - performance.now()) / 1000));
        session
          .publish(topic, body, {
            messageExpiryInterval,
            ...properties,
            qos,
            wait: true,
            signal: withdraw.signal,
            responseTopic: replyTopic,
            correlationData: token,
          })
          .then((result) => {
            if (result?.reasonCode === 0x10) call.fail(noResponse('No subscriber for the MQTT request', 0x10));
          }, call.fail);
      },
      reply(message) {
        if (isLate()) expire();
        else if (finish()) outcome.resolve(message);
      },
      fail(error) {
        if (finish()) outcome.reject(error);
      },
    };
    const onAbort = (): void => {
      call.fail(signal?.reason);
    };
    const timer = setTimeout(expire, timeoutMs);
    observed?.addEventListener('abort', onAbort, { once: true });
    pending++;
    queued.add(call);
    if (!preparing) {
      if (ready !== undefined && isSameConnection()) call.send(ready);
      else void prepare();
    }
    return outcome.promise;
  }

  return { request };
}

/** What a request handler returns: a payload, a payload with properties, or nothing for no reply. */
export type Reply =
  | string
  | ReadonlyBytes
  | (RequestProperties & {
      /** The content of the reply. A string is sent as UTF-8. */
      readonly payload: string | ReadonlyBytes;
    })
  | undefined;

/** Handles one request. The client sends what it returns to the Response Topic of the request. */
export type RequestHandler<Bytes extends Uint8Array = Uint8Array> = (
  this: void,
  message: ReceivedMessage<Bytes>,
) => Reply | Promise<Reply>;

/** The options of `respond`, which reads them once. */
export interface RespondOptions<Bytes extends Uint8Array = Uint8Array> {
  /**
   * Whether the client may publish the reply to `topic`. The sender of a request chooses that topic, so check it, for example
   * against the start of the topics where your requesters listen. The handler runs in any case.
   */
  readonly allow: (this: void, topic: string, message: ReceivedMessage<Bytes>) => boolean;
  /**
   * Called when a reply cannot be sent and the session goes on, for example when the broker refuses the topic. The client
   * then acknowledges the request, although its sender gets no reply.
   */
  readonly onReplyError: (this: void, error: unknown, message: ReceivedMessage<Bytes>) => void | Promise<void>;
  /** The QoS of the reply. Defaults to 1. */
  readonly qos?: 0 | 1 | 2;
}

/**
 * Make a message handler that publishes what `handler` returns to the Response Topic of the message, with its Correlation
 * Data. The client acknowledges a QoS 1 or QoS 2 request after the broker accepted the reply. After a lost connection the
 * same request can arrive again, so `handler` has to accept that.
 *
 * `client` returns the client that receives the requests. For a reconnecting client return the client itself. The promise of
 * its `session()` can belong to a later connection, which must not get the reply.
 */
export function respond<Bytes extends Uint8Array>(
  client: (this: void) => ReplyClient<Bytes>,
  handler: RequestHandler<Bytes>,
  options: RespondOptions<Bytes>,
): MessageHandler<Bytes> {
  const { allow, onReplyError, qos = 1, ...rest } = options;
  checkOptionNames(rest, 'respond');
  for (const callback of [client, handler, allow, onReplyError])
    if (typeof callback !== 'function') throw invalid('MQTT respond needs a client function, a handler, allow and onReplyError');

  const answer: MessageHandler<Bytes> = async (message) => {
    // The handler may change the message.
    const { responseTopic, correlationData } = message;
    const token = correlationData === undefined ? undefined : new Uint8Array(correlationData);
    const allowed = responseTopic !== undefined && allow(responseTopic, message);
    // Taken before the handler runs. After slow work another connection can be open.
    const receiver = allowed ? client() : undefined;
    const target =
      receiver === undefined ? undefined : Promise.resolve('currentSession' in receiver ? receiver.currentSession() : receiver);
    // The handler can still run when the attempt fails.
    target?.catch(() => {});
    const reply = await handler(message);
    if (reply === undefined || target === undefined || responseTopic === undefined) return;
    const { payload, properties } =
      typeof reply === 'object' && 'payload' in reply
        ? { payload: reply.payload, properties: pickProperties(reply) }
        : { payload: reply, properties: {} };
    try {
      await (
        await target
      ).publish(responseTopic, payload, {
        ...properties,
        qos,
        wait: true,
        ...(token === undefined ? {} : { correlationData: token }),
      });
    } catch (error) {
      if (!(error instanceof MqttError) || error.fatal) throw error;
      await onReplyError(error, message);
    }
  };
  return answer;
}
