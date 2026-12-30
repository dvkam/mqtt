import { RetryableOpeningError } from './authBinding.js';
import { handlerFailures } from './deliveryBinding.js';
import { notifyObserver } from './diagnostics.js';
import { checkConnectionSignal } from './util/signal.js';
import { ownOptions } from './util/ownOptions.js';
import { variableByteIntegerSize } from './util/bytes.js';
import { utf8Length } from './util/utf8.js';
import { validateTopic } from './util/validateTopic.js';
import { MqttError, transportFailure, type MqttErrorCode } from './mqttError.js';
import { resolveConnectTimeout } from './timeout.js';
import type {
  ClientFactory,
  ClientSession,
  DisconnectOptions,
  SessionEnd,
  SessionEndObserver,
  SessionStatus,
  SubscribeResult,
  MessageHandler,
  DroppedPublication,
  UncertainPublication,
} from './session.js';
import { batchSubscribeOutcomes, subscriptionFlagsProblem, type SubscriptionFlags } from './subscriptionFlags.js';
import {
  bindSessionState,
  isSessionExpiryInterval,
  sessionBinding,
  type SessionEvents,
  type SessionState,
} from './sessionState.js';

/** The factory options that `createReconnectingClient` reads, or replaces with its own on each attempt. */
export interface Reconnectable {
  /** With `resume`, later attempts use the identifier the broker assigned to an empty one. */
  clientId?: string;
  /**
   * Defaults to false with a session file and true otherwise. With `resume`, the attempts use this flag until a session
   * connects. Later attempts send false, and true again after `resetSession()`. Without `resume`, false needs a
   * `sessionState`. If the broker resumes a session the state does not hold, the client stops with reason `fatal` and
   * `ERR_MQTT_SESSION_MISSING`. This can happen when the first CONNACK was lost.
   */
  cleanStart?: boolean;
  /**
   * The client passes it on unchanged. With `resume`, it must be an integer from 1 to 4,294,967,295, so the broker keeps
   * the session after a connection ends.
   */
  sessionExpiryInterval?: number;
  /** With `resume`, the client uses a supplied session file or creates its own state in memory for all attempts. */
  sessionState?: SessionState;
  /** Called with every session end of every attempt, after the reconnecting client has handled that end. */
  onSessionEnd?: SessionEndObserver;
  /**
   * Aborting it stops the reconnecting client with reason `aborted`. Each attempt receives `AbortSignal.any` of this
   * signal and the client's own signal, which aborts when the client stops while the attempt opens.
   */
  signal?: AbortSignal;
}

/**
 * Keeps the literals of an inline `will` and `tls`, which TypeScript would otherwise widen, such as `qos: 1` to
 * `number`. The union with `object` leaves every other option to the factory, which decides what it accepts.
 */
type InlineOptions =
  | {
      will?: {
        readonly qos?: 0 | 1 | 2;
        readonly payloadFormatIndicator?: 0 | 1;
        readonly userProperties?: readonly (readonly [string, string])[];
      };
      tls?: { readonly minVersion?: TlsVersion; readonly maxVersion?: TlsVersion };
    }
  | object;
type TlsVersion = 'TLSv1' | 'TLSv1.1' | 'TLSv1.2' | 'TLSv1.3';

/**
 * A subscription the reconnecting client makes after a CONNACK, in the order given, unless it knows that the session
 * already holds its subscriptions.
 */
export interface SubscriptionIntent<Bytes extends Uint8Array = Uint8Array> extends Readonly<SubscriptionFlags> {
  /** The topic filter. */
  readonly topic: string;
  /** The requested QoS. Defaults to 0. */
  readonly qos?: 0 | 1 | 2;
  /**
   * Receives the messages of this subscription, as the `onMessage` option of `subscribe()` does. On a resumed session it
   * also receives the messages that arrive before the `connected` event.
   */
  readonly onMessage?: MessageHandler<Bytes>;
}

/** The outcome of one subscription after a CONNACK. A refused SUBACK keeps the session. */
export type SubscriptionRestore = Readonly<
  {
    /** The topic filter of the intent. */
    topic: string;
    /** The QoS the intent requested, 0 when it set none. */
    qos: 0 | 1 | 2;
  } & (
    | {
        /** The SUBACK result. */
        result: SubscribeResult;
      }
    | {
        /** The rejection of `subscribe()`, such as `ERR_MQTT_REFUSED` for a refused SUBACK. */
        error: unknown;
      }
  )
>;

type Acknowledgment<Kind extends 'puback' | 'pubrec' | 'pubcomp'> = Readonly<{
  /**
   * The broker answered a publication that a resumed session continued. `puback` ends a QoS 1 publication that the
   * session sent again. `pubrec` answers a QoS 2 PUBLISH that the session sent again. Below 0x80 the broker has the
   * message and the session sends PUBREL. From 0x80 the broker refused it and the exchange ended. `pubcomp` ends a QoS 2
   * publication, after a PUBREL that followed that `pubrec` or that the session sent again.
   */
  kind: Kind;
  /** The topic it was published to. */
  topic: string;
  /** The Packet Identifier it was sent with. */
  messageId: number;
  /** The `tag` of its publish call. Absent when the call had none. */
  tag?: string;
  /**
   * The reason code of the PUBACK, PUBREC or PUBCOMP. Below 0x80 means the broker accepted the publication. A PUBCOMP
   * carries 0, or 0x92 when the broker no longer knew the Packet Identifier, and both end the exchange.
   */
  reasonCode: number;
}>;

/** What `onReconnect` receives. */
export type ReconnectEvent<Bytes extends Uint8Array = Uint8Array> =
  | Readonly<{
      /**
       * A session connected, and `session()` resolves with it. The client made its subscriptions first, unless it knows
       * that the session already holds them.
       */
      kind: 'connected';
      /** The number of sessions that connected, starting at 1. A failed attempt does not count. */
      generation: number;
      /** The number of attempts since the last stable session, starting at 1, including this one. */
      attempt: number;
      /** The session that connected. */
      session: Readonly<ClientSession<Bytes>>;
      /**
       * How the session of the previous `connected` event ended. Its `uncertain` field lists the QoS 1 and QoS 2
       * publications whose outcome is unknown. Failed attempts since then do not replace it. Absent on the first
       * `connected` event.
       */
      previous?: SessionEnd;
      /**
       * One outcome for each entry of `subscriptions` in the options, in the same order. Empty when the client made
       * none, because it knows that the session holds them. The client also subscribes on a resumed session when it
       * does not know that, so `resumed: true` does not mean that there is no outcome to check.
       */
      subscriptions: readonly SubscriptionRestore[];
      /** The CONNACK Session Present flag. True when the broker resumed the session that an earlier CONNECT started. */
      resumed: boolean;
      /**
       * With `resume`, the stored QoS 1 and QoS 2 publications that this session continues with their Packet Identifiers.
       * First come the QoS 2 publications that have their PUBREC, with `acknowledged` true. The session sends only their
       * PUBREL, and the broker's Receive Maximum does not hold a PUBREL back. The others follow in the order they were
       * first sent. The session sends each PUBLISH again with DUP set, within the Receive Maximum. Absent when there are
       * none. `puback`, `pubrec` and `pubcomp` events report the broker's answers. A publication that the session does
       * not finish before it ends stays stored, so a later `connected` event lists it in `resent` or `dropped` again.
       */
      resent?: readonly UncertainPublication[];
      /**
       * With `resume`, the stored QoS 1 and QoS 2 publications the client dropped since the last `connected` event, because the
       * broker answered with Session Present false or `resetSession()` was called. The client does not send them again,
       * and their outcome is unknown. An entry with `acknowledged` false carries the `payload` and `options` for a new
       * `publish()`. Absent when there are none.
       */
      dropped?: readonly DroppedPublication[];
    }>
  | (Acknowledgment<'puback'> & { readonly outboxId?: string })
  | Acknowledgment<'pubrec'>
  | Acknowledgment<'pubcomp'>
  | Readonly<{
      /** An attempt failed or a session ended, and the client waits before the next attempt. */
      kind: 'retrying';
      /** The number the next attempt will have, counted since the last stable session. */
      attempt: number;
      /** The wait before the next attempt, in milliseconds. */
      delayMs: number;
      /**
       * The error that ended the attempt or the session. For a handler failure this is the same error that
       * `onSessionEnd` receives. A non-fatal `MqttError` becomes a fatal copy whose `cause` is the original.
       */
      error: Readonly<Error>;
    }>
  | Readonly<{
      /** The client stopped and opens no more connections. */
      kind: 'stopped';
      /**
       * `disconnect` after a disconnect call, `aborted` after the signal aborted, `refused` after a CONNACK refusal that
       * does not retry, `fatal` after another error that does not retry, and `exhausted` after `maxAttempts` attempts.
       */
      reason: 'disconnect' | 'aborted' | 'refused' | 'fatal' | 'exhausted';
      /** The error that `session()` now rejects with. Absent for reason `disconnect`. */
      error?: Readonly<Error>;
      /** The publications that the client dropped since the last `connected` event, as in that event. Absent when there are none. */
      dropped?: readonly DroppedPublication[];
    }>;

/**
 * The reconnect policy. `createReconnectingClient` throws `ERR_MQTT_INVALID_ARGUMENT` at once when a value in it is invalid, when `signal` is not an AbortSignal, or when
 * `resume` is set and the factory options have no `sessionExpiryInterval` from 1 to 4,294,967,295.
 */
export interface ReconnectOptions<Bytes extends Uint8Array = Uint8Array> {
  /**
   * The subscriptions the session is to hold. After a CONNACK the client sends one SUBSCRIBE for each, unless it knows
   * that the session already holds them. It knows that once a `connected` event has listed a SUBACK, also a refused
   * one, or an `ERR_MQTT_INVALID_ARGUMENT` error for every entry. It no longer knows after a CONNACK with Session
   * Present false, and after an attempt that ended without a `connected` event. An attempt that ended with a refused
   * CONNACK, or before `create` supplied a factory, changes nothing. A SUBSCRIBE for a subscription that the session
   * holds replaces it, and the broker sends the retained messages that match the filter again.
   */
  readonly subscriptions?: readonly SubscriptionIntent<Bytes>[];
  /**
   * Resume the MQTT session on later attempts. Every attempt after a connected session sends Clean Start false and shares
   * one session state, so a session the broker resumed continues the unfinished QoS 1 and QoS 2 exchanges and keeps its
   * subscriptions. Needs `sessionExpiryInterval` from 1 to 4,294,967,295 in the factory options. Defaults to false.
   */
  readonly resume?: boolean;
  /**
   * The ceiling of the delay before the second attempt, in milliseconds. The client draws the delay from half to all of
   * the ceiling, and the ceiling doubles for each later attempt. A finite number of 0 or more. Defaults to 1,000. Zero disables the delay on every
   * attempt. Set a finite `maxAttempts` with zero to avoid retrying indefinitely without a pause.
   */
  readonly initialDelayMs?: number;
  /**
   * The highest ceiling of the delay between attempts, in milliseconds. A finite number of 0 or more. A value below
   * `initialDelayMs` is raised to `initialDelayMs`. The client never waits longer than 2,147,483,647, the limit of a
   * timer. Defaults to 30,000.
   */
  readonly maxDelayMs?: number;
  /**
   * The number of attempts since the last stable session after which a failure stops the client with reason
   * `exhausted`. An attempt whose session connected but ended before `stableAfterMs` counts. A number of 0 or more.
   * Defaults to `Infinity`, which keeps retrying, even before the first session connects.
   */
  readonly maxAttempts?: number;
  /**
   * Retry these CONNACK refusals when `create` can refresh the login on each attempt. Choose Bad User Name or Password
   * (0x86), Not authorized (0x87) or Bad authentication method (0x8c). Without this option a refused login stops the
   * client. Repeated failures can lock an account. With the default delays, refusals can continue at two to four per
   * minute. To limit only refused logins, count them in `onReconnect` and call `disconnect()`. The `maxAttempts` limit
   * counts all failures together.
   */
  readonly retryLogin?: readonly (0x86 | 0x87 | 0x8c)[];
  /**
   * A session that lasts this many milliseconds after its `connected` event resets the attempt count when it ends.
   * A finite number of 0 or more. Defaults to `maxDelayMs`.
   */
  readonly stableAfterMs?: number;
  /**
   * How long the client waits for a promise that `create` returned, in milliseconds. An integer from 1 to 2,147,483,647.
   * Defaults to 30,000. After that the client aborts the `signal` of the attempt and retries.
   */
  readonly createTimeoutMs?: number;
  /** A source of numbers in [0, 1) for the jitter. Defaults to `Math.random`. */
  readonly random?: () => number;
  /** Receives every `connected`, `retrying` and `stopped` event. A thrown error or a rejection is ignored. */
  readonly onReconnect?: (this: void, event: ReconnectEvent<Bytes>) => void | Promise<void>;
}

/** A client that opens a new session after each failure. */
/** Why the last attempt or session failed. It has no message and no cause, because both can hold a URL or a credential. */
export interface ReconnectFailure {
  /**
   * `create` when the function that builds the factory failed, `connect` when no session opened, and `session` when an open
   * session ended.
   */
  readonly stage: 'create' | 'connect' | 'session';
  /** The code of an `MqttError`. Absent for any other error, such as one of a socket. */
  readonly code?: MqttErrorCode;
  /** The MQTT reason code from the broker, when there is one. */
  readonly reasonCode?: number;
}

/** What a reconnecting client does at one moment. An application can log it or show it in a health check. */
export interface ReconnectStatus {
  /** `connecting` until the subscriptions are made, and `waiting` between two attempts. */
  readonly state: 'connecting' | 'connected' | 'waiting' | 'stopped';
  /** The number of `connected` events so far. */
  readonly generation: number;
  /**
   * The number of the attempt since the last stable session, as in the events. While the client waits, it is the number of
   * the next attempt. 0 before the first attempt.
   */
  readonly attempt: number;
  /** The time until the next attempt in milliseconds, while the client waits. */
  readonly retryInMs?: number;
  /** The last failure. Absent while a session is connected and before anything failed. */
  readonly failure?: ReconnectFailure;
  /** The reason of the `stopped` event. */
  readonly stopReason?: 'aborted' | 'disconnect' | 'exhausted' | 'fatal' | 'refused';
  /**
   * What `status()` of the open session returns, also while its subscriptions are being made and while it disconnects. A
   * session that your own factory made decides itself what that is.
   */
  readonly session?: SessionStatus;
}

export interface ReconnectingClient<Bytes extends Uint8Array = Uint8Array> {
  /** The state of the last session the client accepted, also while waiting or after it stopped. */
  readonly sessionState?: SessionState | undefined;
  /**
   * The current session, or the next one once it connects and its subscriptions are made. Repeated calls return the same
   * promise until that session ends. After the client stops, it rejects with the error of the `stopped` event, or with
   * `ERR_MQTT_CLOSING` after a disconnect.
   */
  session(): Promise<ClientSession<Bytes>>;
  /**
   * The session of the latest attempt, never that of a later one. It fulfills once the broker accepted the connection, which
   * is before the subscriptions are made, and rejects when the attempt fails. After the session ended, it still returns that
   * session, whose calls reject. A message handler can use it to publish on the connection that delivered the message. It
   * has to call it before its first `await`, because a later call can return the session of the next attempt.
   */
  currentSession(): Promise<ClientSession<Bytes>>;
  /**
   * Starts the next attempt now when the client waits for its retry timer, and clears that timer. The attempt counts
   * toward `maxAttempts` as one the timer started would. Returns true when it started an attempt. While an attempt
   * opens, while a session is connected and after the client stopped, it does nothing and returns false.
   */
  retryNow(): boolean;
  /** What the client does at this moment. Each call returns a new frozen object. */
  status(): ReconnectStatus;
  /** Stops reconnecting, then disconnects the current session with `options`. */
  disconnect(options?: Readonly<DisconnectOptions>): Promise<void>;
  /**
   * With `resume`, start a new session on the next attempt. That attempt drops the stored QoS 1 and QoS 2 publications, lists them in
   * `dropped` of the next `connected` event and sends Clean Start true until a session connects. A connected session
   * keeps running. Has no effect without `resume`.
   */
  resetSession(): void;
}

// MQTT 5 CONNACK reasons worth another attempt: Server unavailable, Server busy, Quota exceeded, Connection rate exceeded.
const retryRefusals: ReadonlySet<number | undefined> = new Set([0x88, 0x89, 0x97, 0x9f]);
// Broker DISCONNECT reasons that stop: Malformed Packet, Protocol Error, Not authorized, Session taken over, Use another
// server and Server moved.
const stopDisconnects: ReadonlySet<number | undefined> = new Set([0x81, 0x82, 0x87, 0x8e, 0x9c, 0x9d]);
// Whether a failure with this code retries. The reason code decides for ERR_MQTT_REFUSED and ERR_MQTT_BROKER_DISCONNECT.
const retries: Readonly<Record<MqttErrorCode, boolean>> = {
  ERR_MQTT_CAPACITY: false,
  ERR_MQTT_RECEIVE_LIMIT: true,
  ERR_MQTT_TIMEOUT: true,
  ERR_MQTT_REFUSED: false,
  ERR_MQTT_PROTOCOL: false,
  ERR_MQTT_BROKER_DISCONNECT: false,
  ERR_MQTT_CLOSING: false,
  ERR_MQTT_TRANSPORT: true,
  ERR_MQTT_AUTHENTICATION: false,
  ERR_MQTT_ABORTED: false,
  ERR_MQTT_INVALID_ARGUMENT: false,
  ERR_MQTT_SESSION_CONFLICT: true,
  ERR_MQTT_SESSION_MISSING: false,
  ERR_MQTT_SESSION_IN_USE: false,
  ERR_MQTT_SESSION_STORE: false,
  ERR_MQTT_NO_RESPONSE: false,
};

type StopReason = Extract<ReconnectEvent, { kind: 'stopped' }>['reason'];

function isCode(code: unknown): code is MqttErrorCode {
  return typeof code === 'string' && Object.hasOwn(retries, code);
}

function describeFailure(stage: ReconnectFailure['stage'], error: unknown): ReconnectFailure {
  try {
    if (error instanceof MqttError) {
      const { code, reasonCode } = error;
      // The application's factory can throw an MqttError whose fields hold anything, and the snapshot can end up in a log.
      return Object.freeze({
        stage,
        ...(isCode(code) ? { code } : {}),
        ...(reasonCode !== undefined && Number.isInteger(reasonCode) && reasonCode >= 0 && reasonCode <= 255 ? { reasonCode } : {}),
      });
    }
  } catch {
    // A field that throws says nothing about the failure.
  }
  return Object.freeze({ stage });
}

function captureLoginRetries(value: unknown): readonly number[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value)) throw invalid('retryLogin must be an array');
  const entries: readonly unknown[] = value;
  const reasons: number[] = [];
  for (const reason of entries) {
    if (reason !== 0x86 && reason !== 0x87 && reason !== 0x8c)
      throw invalid('retryLogin accepts only CONNACK reasons 0x86, 0x87 and 0x8c');
    if (!reasons.includes(reason)) reasons.push(reason);
  }
  return reasons;
}

function stopReason(
  error: Readonly<Error>,
  { stage, code, reasonCode }: ReconnectFailure,
  retryLogin: readonly number[] | undefined,
): 'refused' | 'fatal' | undefined {
  if (error instanceof RetryableOpeningError) return undefined;
  if (error instanceof MqttError) {
    if (code === 'ERR_MQTT_REFUSED') {
      if (stage === 'connect' && reasonCode !== undefined && retryLogin?.includes(reasonCode) === true && refusedConnack(error))
        return undefined;
      return retryRefusals.has(reasonCode) ? undefined : 'refused';
    }
    if (code === 'ERR_MQTT_BROKER_DISCONNECT') return stopDisconnects.has(reasonCode) ? 'fatal' : undefined;
    return code !== undefined && retries[code] ? undefined : 'fatal';
  }
  // Node rejects an option of its own that is out of range, such as a port, with a RangeError on every attempt.
  return error instanceof RangeError ? 'fatal' : undefined;
}

/**
 * Whether the client is done with the intent for this session. It is after a SUBACK, also a refused one, because the
 * broker has answered. It is after `ERR_MQTT_INVALID_ARGUMENT`, which the client raises before it writes a SUBSCRIBE. Its
 * own options cause that error on every connection, or the CONNACK ruled the filter out, which is an answer like a refused
 * SUBACK. It is not after `ERR_MQTT_CAPACITY`, because the next connection can have other limits.
 */
function settled(outcome: SubscriptionRestore): boolean {
  if ('result' in outcome) return true;
  const { error } = outcome;
  return error instanceof MqttError && (error.code === 'ERR_MQTT_REFUSED' || error.code === 'ERR_MQTT_INVALID_ARGUMENT');
}

/**
 * Whether `error` is the rejection of `connect()` after a refused CONNACK. That is the only error of the client with
 * this code that is fatal and has no cause, because the refusal of any other acknowledgment is not fatal, and the fatal
 * copy that ends a session when a handler rethrows such a refusal has the original as its cause.
 */
function refusedConnack(error: Readonly<Error>): boolean {
  try {
    return error instanceof MqttError && error.code === 'ERR_MQTT_REFUSED' && error.fatal && error.cause === undefined;
  } catch {
    // An error with a field that throws comes from the application, not from a CONNACK.
    return false;
  }
}

function invalid(message: string): MqttError {
  return new MqttError('ERR_MQTT_INVALID_ARGUMENT', message);
}

/** A checked copy of a subscription, without the options it does not set. */
function captureIntent<Bytes extends Uint8Array>(entry: Readonly<SubscriptionIntent<Bytes>>): SubscriptionIntent<Bytes> {
  const given: unknown = entry;
  if (typeof given !== 'object' || given === null) throw invalid('An MQTT subscription must be an object');
  const { topic, qos, noLocal, retainAsPublished, retainHandling, onMessage } = entry;
  if (!validateTopic(topic)) throw invalid('Invalid MQTT subscription topic filter');
  const { level, handler }: Readonly<Record<'level' | 'handler', unknown>> = { level: qos, handler: onMessage };
  if (level !== undefined && level !== 0 && level !== 1 && level !== 2) throw invalid('Invalid MQTT subscription QoS');
  if (handler !== undefined && typeof handler !== 'function') throw invalid('Invalid MQTT subscription handler');
  const problem = subscriptionFlagsProblem(topic, { noLocal, retainAsPublished, retainHandling });
  if (problem !== undefined) throw invalid(problem);
  return {
    topic,
    ...(qos === undefined ? {} : { qos }),
    ...(noLocal === undefined ? {} : { noLocal }),
    ...(retainAsPublished === undefined ? {} : { retainAsPublished }),
    ...(retainHandling === undefined ? {} : { retainHandling }),
    ...(onMessage === undefined ? {} : { onMessage }),
  };
}

function milliseconds(value: number | undefined, fallback: number, name: string): number {
  if (value === undefined) return fallback;
  if (!(Number.isFinite(value) && value >= 0)) throw invalid(name + ' must be a finite number of 0 or more');
  return value;
}

// The longest delay of setTimeout, about 24.9 days.
const maxTimerMs = 2_147_483_647;

function closed(): MqttError {
  return new MqttError('ERR_MQTT_CLOSING', 'Client disconnected');
}

interface Waiter<Bytes extends Uint8Array> {
  readonly promise: Promise<ClientSession<Bytes>>;
  readonly resolve: (session: Readonly<ClientSession<Bytes>>) => void;
  readonly reject: (reason: Readonly<Error>) => void;
}

function waiter<Bytes extends Uint8Array>(): Waiter<Bytes> {
  let resolve: (session: Readonly<ClientSession<Bytes>>) => void = () => {};
  let reject: (reason: Readonly<Error>) => void = () => {};
  const promise = new Promise<ClientSession<Bytes>>((onResolve, onReject) => {
    resolve = onResolve;
    reject = onReject;
  });
  // A caller that never asks for this session must not see an unhandled rejection.
  promise.catch(() => {});
  return { promise, resolve, reject };
}

/** A promise of another realm, such as one of node:fs inside a Jest test, is no instance of this Promise. */
function isPromise<Value extends object>(value: Readonly<Value | Promise<Value>>): value is Promise<Value> {
  return 'then' in value && typeof value.then === 'function';
}

/** Wait for `pending`, which does not have to observe `signal`. The deadline aborts `controller`, and so `signal`. */
async function beforeDeadline<Value>(
  pending: Readonly<Promise<Value>>,
  signal: AbortSignal,
  controller: Readonly<AbortController>,
  timeoutMs: number,
): Promise<Value> {
  const aborted = Promise.withResolvers<never>();
  const abort = (): void => {
    aborted.reject(signal.reason);
  };
  // A listener of `create` can stop the event of its own signal, so this one listens to another.
  const observed = AbortSignal.any([signal]);
  // `create` can stop the client before it returns its promise.
  if (observed.aborted) abort();
  else observed.addEventListener('abort', abort, { once: true });
  const deadline = setTimeout(() => {
    controller.abort(new MqttError('ERR_MQTT_TIMEOUT', 'MQTT client factory timed out'));
  }, timeoutMs);
  try {
    const value = await Promise.race([pending, aborted.promise]);
    // A listener of `create` can fulfill its promise when the signal aborts, before the abort rejects.
    signal.throwIfAborted();
    return value;
  } catch (error) {
    // The rejection of a canceled request can arrive first, and its error may not name the cause.
    throw signal.aborted ? signal.reason : error;
  } finally {
    clearTimeout(deadline);
    observed.removeEventListener('abort', abort);
  }
}

interface Attempt {
  readonly signal: AbortSignal;
  readonly onSessionEnd: SessionEndObserver;
}

// Each attempt replaces the signal and observer. A resumed session can also replace the identifier, Clean Start and
// session state. A factory must accept those values even if the caller supplied a narrower type.
type ReplacedOptions<Options> = {
  [Key in keyof Options]:
    | Options[Key]
    | (Key extends 'signal' | 'onSessionEnd' | 'clientId' | 'cleanStart' | 'sessionState' ? Required<Reconnectable>[Key] : never);
};

/** The same fields in one object type. A union keeps its members, and the editor shows the fields of the options. */
type Fields<Type> = { [Key in keyof Type]: Type[Key] };

// Every attempt has a signal, so `create` can cancel a request for credentials.
type AttemptOptions<Options> = Fields<ReplacedOptions<Options> & Attempt>;

/**
 * Keep a connection to the broker. `create` builds a fresh one-shot factory for each attempt. For a custom transport
 * with `durable-mqtt/portable`, use `(options: ByteClientOptions) => createTransportClient(transport, options)` so TypeScript
 * can infer the message type of an inline handler.
 *
 * `create` can return a promise, for example to fetch a new password or a signed URL for each attempt. The client retries
 * after a rejection of that promise, whatever the error is. An error that `create` throws synchronously stops the client.
 *
 * After a CONNACK, the client makes `subscriptions` unless it knows that the session already holds them. A QoS 1 or
 * QoS 2 publication that was in flight when a session ended is reported in the next `connected` event. If the session had
 * no `connected` event itself, only `onSessionEnd` reports it. A session that the broker resumes with the same state
 * continues its exchange with its Packet Identifier. Without `resume`, only the factory options can supply that state.
 * Throws `ERR_MQTT_INVALID_ARGUMENT` at once when an option in `reconnect` is invalid, or when `resume` is set and
 * `options` has no `sessionExpiryInterval` from 1 to 4,294,967,295.
 */
export function createReconnectingClient<Options extends Reconnectable & InlineOptions, Bytes extends Uint8Array = Uint8Array>(
  create: (options: AttemptOptions<Options>) => ClientFactory<Bytes> | Promise<ClientFactory<Bytes>>,
  options: Options,
  reconnect: Readonly<ReconnectOptions<Bytes>> = {},
): ReconnectingClient<Bytes> {
  const initialDelayMs = milliseconds(reconnect.initialDelayMs, 1000, 'initialDelayMs');
  const maxDelayMs = Math.max(initialDelayMs, milliseconds(reconnect.maxDelayMs, 30_000, 'maxDelayMs'));
  const {
    maxAttempts = Number.POSITIVE_INFINITY,
    random = Math.random,
    onReconnect,
    resume = false,
    subscriptions = [],
  } = reconnect;
  // The types exclude the values that some of these checks catch, but a JavaScript caller can pass them.
  if (typeof maxAttempts !== 'number' || !(maxAttempts >= 0)) throw invalid('maxAttempts must be a number of 0 or more');
  const retryLogin = captureLoginRetries(reconnect.retryLogin);
  const stableAfterMs = milliseconds(reconnect.stableAfterMs, maxDelayMs, 'stableAfterMs');
  const createTimeoutMs = resolveConnectTimeout(reconnect.createTimeoutMs);
  if (typeof random !== 'function') throw invalid('random must be a function');
  if (onReconnect !== undefined && typeof onReconnect !== 'function') throw invalid('onReconnect must be a function');
  if (typeof resume !== 'boolean') throw invalid('resume must be a boolean');
  const list: unknown = subscriptions;
  if (!Array.isArray(list)) throw invalid('subscriptions must be an array');
  // Each entry and each field is read once. A getter that throws later would otherwise leave an attempt that never ends.
  const intents: SubscriptionIntent<Bytes>[] = [];
  for (const entry of subscriptions) intents.push(captureIntent(entry));
  const userSignal = options.signal;
  checkConnectionSignal(userSignal);
  // An abort reaches a signal of its own, even when another listener on the caller's signal stops the event.
  const ownSignal = userSignal === undefined ? undefined : AbortSignal.any([userSignal]);
  const userEnd = options.onSessionEnd;
  if (resume && !isSessionExpiryInterval(options.sessionExpiryInterval, 1))
    throw invalid('resume needs a sessionExpiryInterval from 1 to 4294967295');

  let state: 'connecting' | 'connected' | 'waiting' | 'stopped' = 'connecting';
  // The number of sessions reported in a connected event.
  let generation = 0;
  // The number of attempts since the last stable session.
  let attempt = 0;
  let next = waiter<Bytes>();
  // Whether `next` still belongs to the session that connected last.
  let taken = false;
  // The session of the latest attempt. A call before the first attempt already gets the promise of that attempt.
  let latest = waiter<Bytes>();
  let started = false;
  let current: Readonly<ClientSession<Bytes>> | undefined;
  let sessionState: SessionState | undefined;
  let assignedClientId: string | undefined;
  let connectedAt = 0;
  let previous: SessionEnd | undefined;
  let timer: ReturnType<typeof setTimeout> | undefined;
  let retryAt = 0;
  let stopError: Readonly<Error> | undefined;
  let stoppedBy: StopReason | undefined;
  let failure: ReconnectFailure | undefined;
  let opening: AbortController | undefined;
  let cleanStart = options.cleanStart;
  let resetRequested = false;
  let dropped: DroppedPublication[] = [];
  // PUBACK events of a resumed session, held until its connected event or its end.
  let held: ReconnectEvent<Bytes>[] | undefined;
  // A file keeps the highest delivery QoS, but only this client knows which subscriptions succeeded.
  let subscribed = false;

  // A function, so a check after an await reads the state instead of the type narrowed before it.
  const stopped = (): boolean => state === 'stopped';

  const report = (event: ReconnectEvent<Bytes>): void => {
    if (onReconnect !== undefined) void notifyObserver(onReconnect, event);
  };

  /** Give the next session a promise of its own, once for each session that connected. */
  const renew = (): void => {
    if (!taken) return;
    taken = false;
    next = waiter();
  };

  const release = (): void => {
    const events = held;
    held = undefined;
    for (const event of events ?? []) report(event);
  };

  const events: SessionEvents = {
    dropped(publications) {
      // Without an observer nobody can take the payloads, so the client does not keep them.
      if (onReconnect !== undefined) for (const publication of publications) dropped.push(publication);
    },
    resent(kind, { topic, tag, outbox }, messageId, reasonCode) {
      const event: ReconnectEvent<Bytes> = {
        kind,
        topic,
        messageId,
        reasonCode,
        ...(outbox ? { outboxId: outbox.id } : {}),
        ...(tag === undefined ? {} : { tag }),
      };
      if (held === undefined) report(event);
      else held.push(event);
    },
  };
  const supplied = resume ? sessionBinding(options.sessionState) : undefined;
  const shared = resume ? (supplied?.file?.attach(events, intents) ?? bindSessionState(events)) : undefined;

  /** The dropped publications for the next event. Each one is reported once, and the client keeps no reference to it. */
  const takeDropped = (): { dropped?: readonly DroppedPublication[] } => {
    const lost = dropped;
    dropped = [];
    return lost.length > 0 ? { dropped: lost } : {};
  };

  const stop = (reason: StopReason, error: Readonly<Error>): void => {
    if (stopped()) return;
    state = 'stopped';
    shared?.detach?.();
    stopError = error;
    stoppedBy = reason;
    clearTimeout(timer);
    timer = undefined;
    ownSignal?.removeEventListener('abort', onUserAbort);
    opening?.abort(error);
    next.reject(error);
    latest.reject(error);
    release();
    const lost = takeDropped();
    report(reason === 'disconnect' ? { kind: 'stopped', reason, ...lost } : { kind: 'stopped', reason, error, ...lost });
  };

  function onUserAbort(): void {
    const reason: unknown = userSignal?.reason;
    stop(
      'aborted',
      reason instanceof Error
        ? reason
        : Object.assign(new MqttError('ERR_MQTT_ABORTED', 'MQTT reconnect aborted', { cause: reason }), { name: 'AbortError' }),
    );
  }

  /** `unsent` says that the attempt ended before it had a factory, so its error says nothing about the broker. */
  const ended = (event: SessionEnd, unsent: boolean, fromHandler: boolean): void => {
    if (stopped()) {
      current = undefined;
      return;
    }
    const opened = current !== undefined;
    if (state === 'connected' && performance.now() - connectedAt >= stableAfterMs) attempt = 0;
    current = undefined;
    release();
    if (state === 'connected') previous = event;
    if (event.kind === 'disconnect') {
      stop('disconnect', closed());
      return;
    }
    if (userSignal?.aborted === true) return;
    const { error } = event;
    failure = describeFailure(unsent ? 'create' : opened ? 'session' : 'connect', error);
    const reason = unsent || fromHandler ? undefined : stopReason(error, failure, retryLogin);
    if (reason !== undefined) {
      stop(reason, error);
      return;
    }
    if (attempt >= maxAttempts) {
      stop('exhausted', error);
      return;
    }
    if (state === 'connected') renew();
    // The application's function runs before the state changes, so a call from it cannot start a second attempt.
    let share: number;
    try {
      share = random();
    } catch (cause) {
      stop('fatal', transportFailure(cause, 'MQTT reconnect random failed'));
      return;
    }
    if (stopped()) return;
    state = 'waiting';
    // From attempt 1,025 the power of two is Infinity, and zero times Infinity is NaN.
    // A timer runs a longer delay than its limit after 1 ms.
    const ceiling = initialDelayMs === 0 ? 0 : Math.min(maxDelayMs, maxTimerMs, initialDelayMs * 2 ** Math.max(0, attempt - 1));
    const delayMs = ceiling / 2 + share * (ceiling / 2);
    timer = setTimeout(open, delayMs);
    retryAt = performance.now() + delayMs;
    report({ kind: 'retrying', attempt: attempt + 1, delayMs, error });
  };

  const restoreOne = async (
    session: Readonly<ClientSession<Bytes>>,
    { topic, qos = 0, ...rest }: Readonly<SubscriptionIntent<Bytes>>,
  ): Promise<SubscriptionRestore> => {
    try {
      return { topic, qos, result: await session.subscribe(topic, { ...rest, qos }) };
    } catch (error) {
      // A fatal MqttError, or an error of another class such as a failed SUBSCRIBE write, ended the session, and
      // onSessionEnd schedules the next attempt.
      if (!(error instanceof MqttError) || error.fatal) throw error;
      return { topic, qos, error };
    }
  };

  const restore = async (session: Readonly<ClientSession<Bytes>>): Promise<SubscriptionRestore[]> => {
    const results: SubscriptionRestore[] = [];
    const { maximumPacketSize, sharedSubscriptionAvailable, wildcardSubscriptionAvailable, subscriptionIdentifiersAvailable } =
      session.connection;
    const unsupported = (topic: string): boolean =>
      (!sharedSubscriptionAvailable && topic.startsWith('$share/')) || (!wildcardSubscriptionAvailable && /[+#]/.test(topic));
    const canShare = (first: Readonly<SubscriptionIntent<Bytes>>, next: Readonly<SubscriptionIntent<Bytes>>): boolean =>
      (first.qos ?? 0) === (next.qos ?? 0) &&
      (first.noLocal === true) === (next.noLocal === true) &&
      (first.retainAsPublished === true) === (next.retainAsPublished === true) &&
      (first.retainHandling ?? 0) === (next.retainHandling ?? 0) &&
      first.onMessage === next.onMessage &&
      !(first.onMessage !== undefined && subscriptionIdentifiersAvailable && supplied?.file !== undefined);
    const fitsPacket = (remaining: number): boolean =>
      maximumPacketSize === undefined || 1 + variableByteIntegerSize(remaining) + remaining <= maximumPacketSize;
    let index = 0;
    while (index < intents.length) {
      const first = intents[index];
      if (first === undefined) break;
      const group: SubscriptionIntent<Bytes>[] = [first];
      index += 1;
      if (!unsupported(first.topic)) {
        // Reserve 5 bytes for the largest Subscription Identifier when a handler needs one.
        let remaining =
          3 + (first.onMessage !== undefined && subscriptionIdentifiersAvailable ? 5 : 0) + 3 + utf8Length(first.topic);
        while (index < intents.length) {
          const next = intents[index];
          if (next === undefined || unsupported(next.topic) || !canShare(first, next)) break;
          const added = remaining + 3 + utf8Length(next.topic);
          if (!fitsPacket(added)) break;
          remaining = added;
          group.push(next);
          index += 1;
        }
      }
      if (group.length === 1) {
        results.push(await restoreOne(session, first));
        continue;
      }
      const { qos = 0, noLocal, retainAsPublished, retainHandling, onMessage } = first;
      const subscribeOptions = {
        qos,
        ...(noLocal === undefined ? {} : { noLocal }),
        ...(retainAsPublished === undefined ? {} : { retainAsPublished }),
        ...(retainHandling === undefined ? {} : { retainHandling }),
        ...(onMessage === undefined ? {} : { onMessage }),
      };
      try {
        const granted = await session.subscribeMany(
          group.map(({ topic }) => topic),
          subscribeOptions,
        );
        for (let offset = 0; offset < group.length; offset += 1) {
          const intent = group[offset];
          const result = granted[offset];
          if (intent !== undefined && result !== undefined) results.push({ topic: intent.topic, qos, result });
        }
      } catch (error) {
        if (!(error instanceof MqttError) || error.fatal) throw error;
        const outcomes = batchSubscribeOutcomes.get(error);
        if (outcomes !== undefined && outcomes.length === group.length) {
          for (let offset = 0; offset < group.length; offset += 1) {
            const intent = group[offset];
            const outcome = outcomes[offset];
            if (intent !== undefined && outcome !== undefined) results.push({ topic: intent.topic, qos, ...outcome });
          }
        } else {
          for (const intent of group) results.push(await restoreOne(session, intent));
        }
      }
    }
    return results;
  };

  function open(): void {
    timer = undefined;
    if (stopped()) return;
    state = 'connecting';
    attempt++;
    if (started) latest = waiter();
    started = true;
    const accepted = latest;
    // A CONNECT that reaches the broker can start a new session there even when its CONNACK never arrives. The client
    // therefore knows nothing about the subscriptions until this attempt reads Session Present true.
    const known = subscribed;
    subscribed = false;
    const thisAttempt = { accepted: false, ended: false };
    const end = (event: SessionEnd, unsent = false): void => {
      if (thisAttempt.ended) return;
      thisAttempt.ended = true;
      accepted.reject(event.kind === 'error' ? event.error : closed());
      sessionState = factory?.sessionState ?? sessionState;
      // A refused CONNACK is the exception. The broker processes Clean Start only for a CONNECT that it accepts (MQTT 5
      // section 3.1.4), so it started no session and the client still knows what it knew. Once connect() resolved, the
      // broker accepted the CONNECT, and an error that then looks like a refused CONNACK comes from the application.
      // An attempt without a factory sent no CONNECT either.
      const fromHandler = handlerFailures.has(event);
      if (unsent || (!thisAttempt.accepted && !fromHandler && event.kind === 'error' && refusedConnack(event.error)))
        subscribed = known;
      ended(event, unsent, fromHandler);
    };
    const superseded = (): boolean => thisAttempt.ended || stopped();
    const controller = new AbortController();
    opening = controller;
    const signal = userSignal === undefined ? controller.signal : AbortSignal.any([userSignal, controller.signal]);
    const onSessionEnd: SessionEndObserver = async (event) => {
      // The session core owns teardown and may still be writing its DISCONNECT.
      if (opening === controller) opening = undefined;
      end(event);
      await userEnd?.(event);
    };
    // The caller's code runs here. An error that left this function would end no attempt and settle no promise.
    const failed = (error: unknown): void => {
      failure = describeFailure('create', error);
      stop('fatal', transportFailure(error, 'MQTT client factory failed'));
    };
    let own: Options;
    try {
      own = ownOptions(options);
    } catch (error) {
      failed(error);
      return;
    }
    let stored: readonly UncertainPublication[] = [];
    const replaced: Options & Attempt = { ...own, onSessionEnd, signal };
    let attemptOptions: AttemptOptions<Options> = replaced;
    // A getter in the options can stop the client. Its stopped event is out, so a reset could no longer report anything.
    if (stopped()) return;
    if (shared !== undefined) {
      // A reset must replace the session under its assigned identifier, even if the first Clean Start goes unanswered.
      if (attemptOptions.clientId === '') assignedClientId ??= shared.state.clientId;
      if (resetRequested) {
        resetRequested = false;
        events.dropped(shared.drop());
        cleanStart = true;
      }
      stored = shared.state.inFlight;
      held = [];
      attemptOptions = { ...attemptOptions, cleanStart, sessionState: shared.state };
      if (attemptOptions.clientId === '' && assignedClientId !== undefined)
        attemptOptions = { ...attemptOptions, clientId: assignedClientId };
    }
    let factory: ClientFactory<Bytes> | undefined;
    let created: ClientFactory<Bytes> | Promise<ClientFactory<Bytes>>;
    try {
      created = create(attemptOptions);
    } catch (error) {
      failed(error);
      return;
    }
    void (async () => {
      try {
        factory = isPromise(created) ? await beforeDeadline(created, signal, controller, createTimeoutMs) : created;
      } catch (error) {
        end({ kind: 'error', error: transportFailure(error, 'MQTT client factory failed') }, true);
        return;
      }
      // The client can stop before the promise fulfills. Then this factory must not open a connection.
      if (superseded()) return;
      let session: Readonly<ClientSession<Bytes>>;
      try {
        session = await factory.connect();
      } catch (error) {
        end({ kind: 'error', error: transportFailure(error, 'MQTT connection failed') });
        return;
      }
      thisAttempt.accepted = true;
      if (superseded()) return;
      opening = undefined;
      current = session;
      accepted.resolve(session);
      sessionState = session.sessionState;
      const resumed = session.connection.sessionPresent;
      if (shared !== undefined) cleanStart = false;
      let holds = resumed && known;
      let subscriptions: SubscriptionRestore[] = [];
      if (!holds) {
        try {
          subscriptions = await restore(session);
        } catch {
          return;
        }
        holds = subscriptions.every(settled);
      }
      if (superseded()) return;
      // Recorded with the connected event, so the application has received every outcome that the client relies on.
      subscribed = holds;
      state = 'connected';
      connectedAt = performance.now();
      failure = undefined;
      generation++;
      taken = true;
      shared?.ready?.(sessionState);
      next.resolve(session);
      report({
        kind: 'connected',
        generation,
        attempt,
        session,
        subscriptions,
        resumed,
        ...(previous === undefined ? {} : { previous }),
        ...(resumed && stored.length > 0 ? { resent: stored } : {}),
        ...takeDropped(),
      });
      release();
    })();
  }

  ownSignal?.addEventListener('abort', onUserAbort, { once: true });
  // The first attempt starts after this function returns, so an onReconnect that refers to the returned client can run.
  queueMicrotask(() => {
    if (userSignal?.aborted === true) onUserAbort();
    else open();
  });

  return {
    // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost developer experience. `session` returns the one stored promise until that session ends, and the test 'returns the same session promise until that session ends' in test/reconnect.test.ts compares the promises with `toBe`. An async method would return a new promise on each call.
    session() {
      // The session tells its observer one microtask after its end. A caller in between must not get the ended session.
      if (state === 'connected' && current?.status().state === 'ended') renew();
      return stopError === undefined ? next.promise : Promise.reject(stopError);
    },
    async currentSession() {
      return latest.promise;
    },
    get sessionState() {
      return sessionState;
    },
    retryNow() {
      if (state !== 'waiting') return false;
      clearTimeout(timer);
      open();
      return true;
    },
    status() {
      return Object.freeze({
        state,
        generation,
        attempt: state === 'waiting' ? attempt + 1 : attempt,
        ...(state === 'waiting' ? { retryInMs: Math.max(0, retryAt - performance.now()) } : {}),
        ...(failure === undefined ? {} : { failure }),
        ...(stoppedBy === undefined ? {} : { stopReason: stoppedBy }),
        ...(current === undefined ? {} : { session: current.status() }),
      });
    },
    async disconnect(disconnectOptions) {
      const session = current;
      stop('disconnect', closed());
      if (session !== undefined) await session.disconnect(disconnectOptions);
    },
    resetSession() {
      if (shared !== undefined) resetRequested = true;
    },
  };
}
