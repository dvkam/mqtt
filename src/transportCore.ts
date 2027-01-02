import { deliveryProvider, type DeliveryOptions } from './deliveryBinding.js';
import { authenticationProvider, type Authentication } from './authBinding.js';
import type { ByteInbound, ByteTransport, ByteWriter } from './byteTransport.js';
import type { BytePlatform } from './bytePlatform.js';
import { resolveInboundTopicAliasMaximum } from './inboundTopicAliases.js';
import { NativeDrain } from './nativeDrain.js';
import { PacketInput } from './packetInput.js';
import {
  allowsNativeWrite,
  joinedBytes,
  recordNativeBudgetFailure,
  resolveNativeWriteLimits,
  writeBudgetExceeded,
  type NativeWriteLimits,
  type WriteTraffic,
} from './nativeWriteBudget.js';
import {
  connectPortable,
  hasHandler,
  resolveKeepAlive,
  resolveReceiveMaximum,
  unhandledReason,
  type PacketTransport,
  type PortableOptions,
} from './portable.js';
import { resolvePublicationLimits } from './publicationAdmission.js';
import type { ClientFactory, ClientSession, ConnectionInfo } from './session.js';
import { resolveSubscriptionLimits } from './subscriptionExchanges.js';
import { resolveConnectTimeout, resolveTimeout } from './timeout.js';
import { invalidOption, MqttError, transportFailure } from './mqttError.js';
import { capturePassword } from './password.js';
import { captureWill, type WillMessage, type WillOptions } from './will.js';
import { isSessionExpiryInterval, sessionBinding, type SessionLease, type SessionState } from './sessionState.js';
import {
  encodeFrame,
  encodePublishBinding,
  encodePublishWithBoundAlias,
  encodeQosZeroAliasPublish,
  encodeQosZeroPublish,
  encodeWithInboundTopicAliasMaximum,
  qosZeroBindingFits,
  type ClientPacket,
} from './wireCodec.js';
import type { ReadonlyBytes, ReadonlyDeep } from './util/bytes.js';
import { checkOptionNames, type OptionNames } from './util/knownOptions.js';
import { rejected } from './util/rejected.js';
import { checkConnectionSignal } from './util/signal.js';
import { validateMqttString } from './util/validateTopic.js';
import { OutboundTopicAliases, resolveOutboundTopicAliasMaximum } from './outboundTopicAliases.js';

export const flushNativeWrites = Symbol('flushNativeWrites');
export type ByteWriterWithFlush = ByteWriter & { [flushNativeWrites]?(): void };

/** The options that the TCP, Node WebSocket and custom transport clients share. */
export interface ByteClientOptions<Bytes extends Uint8Array = Uint8Array>
  extends
    Omit<
      PortableOptions<Bytes>,
      | 'createAuthentication'
      | 'createDelivery'
      | 'will'
      | 'password'
      | 'cleanStart'
      | 'sessionExpiryInterval'
      | 'session'
      | 'onSessionState'
      | 'maximumPacketSize'
      | 'toBytes'
    >,
    SessionOptions,
    DeliveryOptions,
    NativeWriteLimits {
  /** The CONNECT password, at most 65,535 bytes. A string is sent as its UTF-8 bytes. */
  password?: string | Uint8Array;
  /** Ends the connection, or the attempt to open it, when it aborts. */
  signal?: AbortSignal;
  /**
   * The largest incoming MQTT packet in bytes, an integer from 2 to 268,435,460. A larger packet ends the connection.
   * When you set it, the client also sends it as the CONNECT Maximum Packet Size. The broker then discards a larger
   * publication for this client and reports nothing. Defaults to 1 MiB, which the client does not send.
   */
  maxPacketBytes?: number;
  /**
   * A message that the broker publishes after the connection ended without a normal DISCONNECT. The broker does not publish
   * it when a new connection resumes the session before `delayInterval` has passed.
   */
  will?: WillOptions;
  /** Maximum automatic outbound Topic Aliases per connection, from 0 to 65,535. Defaults to 0 (disabled). */
  outboundTopicAliasMaximum?: number;
  /** Maximum inbound Topic Alias per connection, from 0 to 65,535. Defaults to 0 (disabled). */
  inboundTopicAliasMaximum?: number;
}

/** The credentials, CONNECT fields and state used to authenticate, open or resume an MQTT session. */
export interface SessionOptions {
  /** A provider created by enhancedAuthentication from durable-mqtt/auth. */
  authentication?: Authentication;
  /**
   * The CONNECT Clean Start flag. True asks the broker to discard any session it keeps for the client identifier and start
   * a new one. False asks it to resume that session, and the CONNACK Session Present flag in `connection.sessionPresent`
   * says whether it did. Defaults to false for a session file and true otherwise. False needs a `sessionState`.
   * The call rejects with `ERR_MQTT_INVALID_ARGUMENT` when that session can hold a subscription at a QoS that the
   * client has no handler for.
   * While the state holds no session, false also needs a `sessionExpiryInterval` above 0, because the broker would end a
   * session it keeps when a connection without an interval closes.
   */
  cleanStart?: boolean;
  /**
   * The CONNECT Session Expiry Interval: how many seconds the broker keeps the session after the connection closes. An
   * integer from 0 to 4,294,967,295, where 4,294,967,295 means the session does not expire. Defaults to 0, so
   * the session ends with the connection. The broker can change it in CONNACK, and `connection.sessionExpiryInterval`
   * holds the value in effect.
   */
  sessionExpiryInterval?: number;
  /**
   * The QoS 1 and QoS 2 exchanges that a connection did not finish, kept for the next connection of the same session.
   * Pass a state from `createSessionState()`, `openSessionFile()` or a previous connection. Without one, a positive
   * effective Session Expiry Interval makes the client create a state in memory and expose it on the factory and session. A connection
   * with Clean Start false that the broker answers with Session Present true continues the exchanges before any new
   * publication. The state also records whether the
   * broker can deliver at QoS 1 or QoS 2 to a subscription without a handler of its own. A connection with Clean Start
   * false then needs `onMessage`, and `connect()` rejects with `ERR_MQTT_INVALID_ARGUMENT` before the transport opens
   * without it.
   */
  sessionState?: SessionState;
}

const clientOptions: Readonly<Record<keyof ByteClientOptions, 0>> = {
  clientId: 0,
  username: 0,
  password: 0,
  will: 0,
  keepAlive: 0,
  cleanStart: 0,
  sessionExpiryInterval: 0,
  sessionState: 0,
  authentication: 0,
  onMessage: 0,
  onSessionEnd: 0,
  onDiagnostic: 0,
  signal: 0,
  delivery: 0,
  receiveMaximum: 0,
  connectTimeoutMs: 0,
  timeoutMs: 0,
  handlerTimeoutMs: 0,
  maxPacketBytes: 0,
  maxPendingPublishes: 0,
  maxPendingPublishBytes: 0,
  maxWaitingPublishes: 0,
  maxWaitingPublishBytes: 0,
  maxPendingSubscriptions: 0,
  maxPendingSubscriptionBytes: 0,
  maxBufferedBytes: 0,
  reservedControlBytes: 0,
  outboundTopicAliasMaximum: 0,
  inboundTopicAliasMaximum: 0,
};

/** `checkAuthentication` reads these, so the check of the option names skips them. */
const authenticationFields = { authenticationMethod: 0, authenticationData: 0 } as const;

// Reject raw packet fields so a caller cannot silently fall back to an ordinary CONNECT.
function checkAuthentication(options: object): void {
  if (
    ('authenticationMethod' in options && options.authenticationMethod !== undefined) ||
    ('authenticationData' in options && options.authenticationData !== undefined)
  )
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Use the authentication option for MQTT enhanced authentication');
}

/** A value that MQTT cannot encode fails here, before the transport opens, because no later attempt can send it either. */
function checkConnectString(value: unknown, name: 'clientId' | 'username'): void {
  if (typeof value !== 'string' || !validateMqttString(value))
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', `MQTT ${name} must be a string of at most 65,535 UTF-8 bytes without U+0000`);
}

/** The size of a DISCONNECT with a reason code. */
const disconnectBytes = 3;

/** The size of the PUBACKs for the first `count` entries. */
function acknowledgmentBytes(entries: readonly number[], count: number): number {
  let length = count * 4;
  for (let index = 0; index < count; index++) if ((entries[index] ?? 0) < 0) length += 1;
  return length;
}

/** A PUBACK without a reason code reports success (MQTT 5 section 3.4.2.1). A negative entry refuses its message. */
function encodeAcknowledgments(entries: readonly number[], length: number): Uint8Array<ArrayBuffer> {
  const bytes = new Uint8Array(length);
  let offset = 0;
  for (const entry of entries) {
    const messageId = Math.abs(entry);
    bytes[offset] = 0x40;
    bytes[offset + 1] = 2;
    bytes[offset + 2] = messageId >> 8;
    bytes[offset + 3] = messageId;
    if (entry < 0) {
      bytes[offset + 1] = 3;
      bytes[offset + 4] = unhandledReason;
      offset += 1;
    }
    offset += 4;
  }
  return bytes;
}

type CapturedSession = Readonly<{
  cleanStart: boolean;
  sessionExpiryInterval: number | undefined;
  session: SessionLease | undefined;
}>;

function captureSessionOptions(options: Readonly<SessionOptions>, clientId: string, handlesMessages: boolean): CapturedSession {
  const {
    cleanStart: requested,
    sessionExpiryInterval,
    sessionState,
  }: Readonly<Partial<Record<keyof SessionOptions, unknown>>> = options;
  if (requested === undefined && sessionState === undefined && sessionExpiryInterval === undefined)
    return { cleanStart: true, sessionExpiryInterval, session: undefined };
  return validateSessionOptions(requested, sessionState, sessionExpiryInterval, clientId, handlesMessages);
}

function validateSessionOptions(
  requested: unknown,
  sessionState: unknown,
  sessionExpiryInterval: unknown,
  clientId: string,
  handlesMessages: boolean,
): CapturedSession {
  const binding = sessionBinding(sessionState);
  const cleanStart = requested === undefined ? binding?.file === undefined : requested;
  if (typeof cleanStart !== 'boolean') throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT cleanStart must be a boolean');
  if (sessionExpiryInterval !== undefined && !isSessionExpiryInterval(sessionExpiryInterval, 0))
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT sessionExpiryInterval must be an integer from 0 to 4294967295');
  if (sessionState !== undefined && binding === undefined)
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT sessionState must come from createSessionState() or openSessionFile()');
  // MQTT-3.2.2-4: a client without session state must close on Session Present true, so Clean Start false needs one.
  if (!cleanStart && binding === undefined)
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT cleanStart false needs a sessionState');
  if (!cleanStart && binding?.requiresCleanStart() === true)
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Unconfirmed MQTT Clean Start. Retry with cleanStart: true');
  // A CONNECT without a Session Expiry Interval, or with 0, makes the broker end the session when this connection
  // closes (MQTT 5 section 3.1.2.11.2). The client would refuse to continue a session that the state does not hold, and
  // the broker would discard that session all the same. A CONNACK can lower the interval (section 3.2.2.3.2), which
  // this check cannot see. An empty `clientId` is left to `claim`, which reports it.
  if (!cleanStart && clientId !== '' && binding?.holdsSession() === false && (sessionExpiryInterval ?? 0) === 0)
    throw new MqttError(
      'ERR_MQTT_INVALID_ARGUMENT',
      'MQTT cleanStart: false with a sessionState that holds no session needs a sessionExpiryInterval above 0. Use cleanStart: true otherwise',
    );
  // The broker delivers to the subscriptions of a resumed session, so the handlers for them have to exist before the first
  // PUBLISH arrives. MQTT has no answer that makes the broker keep a message for later: a PUBACK or PUBREC with an error
  // code ends the delivery (MQTT-4.4.0-2). Clean Start true makes the broker discard those subscriptions. The state keeps
  // the handlers that subscriptions have of their own.
  const fallbackQos = cleanStart ? 0 : (binding?.fallbackQos() ?? 0);
  if (fallbackQos > 0 && !handlesMessages)
    throw new MqttError(
      'ERR_MQTT_INVALID_ARGUMENT',
      `MQTT session can hold a QoS ${String(fallbackQos)} subscription, which needs a handler. Set onMessage, or name the subscriptions in the handlers of openSessionFile()`,
    );
  const session = binding?.claim(clientId, cleanStart);
  if (session instanceof MqttError) throw session;
  return { cleanStart, sessionExpiryInterval, session };
}

/**
 * A client factory over a byte transport. The first `connect()` opens the transport, and later calls return the same
 * promise. `platform` supplies the framer and the payload type.
 */
export function createByteClient<Bytes extends Uint8Array>(
  transport: Readonly<ByteTransport>,
  options: ReadonlyDeep<ByteClientOptions<Bytes>>,
  platform: Readonly<BytePlatform<Bytes>>,
  ownNames: OptionNames = {},
): ClientFactory<Bytes> {
  let connection: Promise<ClientSession<Bytes>> | undefined;
  let sessionState: SessionState | undefined;
  return {
    get sessionState() {
      return sessionState;
    },
    // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost developer experience. `connect` returns the one stored promise to every caller, which the comment of `createByteClient` documents and the test 'opens once however often the factory connects' in test/byte-transport-conformance.test.ts relies on. An async method would return a new promise on each call, so a caller could no longer compare the promises.
    connect() {
      if (connection) return connection;
      let start = () => {};
      connection = new Promise((resolve, reject) => {
        start = () => {
          void connectOverBytes(transport, options, platform, ownNames, (state) => {
            sessionState = state;
          }).then(resolve, reject);
        };
      });
      // The opener can call connect() before it returns its writer.
      start();
      return connection;
    },
  };
}

/**
 * Own one connection attempt over `transport`: abort, framing and inbound rules, encoding, the write budget and teardown.
 * The transport only opens its connection and adapts its calls.
 */
async function connectOverBytes<Bytes extends Uint8Array>(
  transport: Readonly<ByteTransport>,
  options: ReadonlyDeep<ByteClientOptions<Bytes>>,
  platform: Readonly<BytePlatform<Bytes>>,
  ownNames: OptionNames,
  onSessionState: (state: SessionState) => void,
): Promise<ClientSession<Bytes>> {
  const { name, supportsSharedSubscriptions = true, supportsPassword = true } = transport;
  const { clientId, onDiagnostic, onSessionEnd, onMessage, signal } = options;
  const isAborted = (): boolean => signal?.aborted === true;
  const abortReason = () => {
    const reason: unknown = signal?.reason;
    return reason instanceof Error
      ? reason
      : Object.assign(new MqttError('ERR_MQTT_ABORTED', name + ' connection aborted', { cause: reason }), { name: 'AbortError' });
  };
  checkConnectionSignal(signal);
  if (isAborted()) throw abortReason();

  const connectTimeoutMs = resolveConnectTimeout(options.connectTimeoutMs);
  const timeoutMs = resolveTimeout(options.timeoutMs);
  const { handlerTimeoutMs } = options;
  if (handlerTimeoutMs !== undefined) resolveTimeout(handlerTimeoutMs);
  const publicationLimits = resolvePublicationLimits(options);
  const subscriptionLimits = resolveSubscriptionLimits(options);
  const writeLimits = resolveNativeWriteLimits(options);
  const inboundAliasMaximum = resolveInboundTopicAliasMaximum(options.inboundTopicAliasMaximum);
  const { maxPacketBytes } = options;
  const input = new PacketInput(maxPacketBytes, platform, inboundAliasMaximum);
  let will: WillMessage | undefined;
  let password: Uint8Array | undefined;
  let username: string | undefined;
  let keepAlive: number;
  let receiveMaximum: number;
  let sessionOptions: CapturedSession;
  let aliasMaximum: number;
  let createDelivery: ReturnType<typeof deliveryProvider>;
  let createAuthentication: ReturnType<typeof authenticationProvider>;
  try {
    checkAuthentication(options);
    checkOptionNames(options, 'MQTT client', clientOptions, ownNames, authenticationFields);
    createAuthentication = authenticationProvider(options.authentication);
    keepAlive = resolveKeepAlive(options.keepAlive);
    receiveMaximum = resolveReceiveMaximum(options.receiveMaximum);
    createDelivery = deliveryProvider(options.delivery, receiveMaximum);
    checkConnectString(clientId, 'clientId');
    ({ username } = options);
    if (username !== undefined) checkConnectString(username, 'username');
    const suppliedPassword = supportsPassword ? options.password : undefined;
    if (suppliedPassword !== undefined) password = capturePassword(suppliedPassword);
    will = captureWill(options.will);
    aliasMaximum = resolveOutboundTopicAliasMaximum(options.outboundTopicAliasMaximum);
    sessionOptions = captureSessionOptions(options, clientId, hasHandler(onMessage));
  } catch (error) {
    if (isAborted()) throw abortReason();
    throw invalidOption(error, 'Invalid MQTT connection option');
  }

  // Cancels the open while no writer exists.
  const opening = new AbortController();
  let writer: ByteWriterWithFlush | undefined;
  let forcedClose: Promise<void> | undefined;
  // Whether the transport reported its end, a failure or input the core rejected.
  let inputEnded = false;
  const release = () => {
    signal?.removeEventListener('abort', abort);
  };
  const forceClose = async (opened: ByteWriter): Promise<void> => {
    if (forcedClose) return forcedClose;
    let start = () => {};
    forcedClose = new Promise<void>((resolve) => {
      start = () => {
        // The async call turns a writer's synchronous throw into the same rejection as its rejected close promise.
        resolve((async () => opened.close(true))());
      };
    });
    // A writer can report end or failure synchronously while closing.
    start();
    await forcedClose;
    return undefined;
  };
  // Between the open resolving and `writer` being set, neither branch reaches the transport. The session's `listen` then
  // reports the recorded failure at once, and the core closes the writer when `connectPortable` rejects.
  const teardown = (reason: Readonly<Error>) => {
    sessionOptions.session?.ending?.();
    if (!writer) {
      opening.abort(reason);
      return;
    }
    // The input already holds the outcome, so a failing close has nothing left to report.
    void forceClose(writer).catch(() => {});
  };
  const finish = (reason: Readonly<Error> | undefined) => {
    release();
    if (inputEnded || reason === undefined) return;
    inputEnded = true;
    teardown(reason);
  };
  const abort = () => {
    release();
    const reason = input.retire('abort', abortReason()) ?? abortReason();
    teardown(reason);
  };
  signal?.addEventListener('abort', abort, { once: true });

  const inbound: ByteInbound = {
    bytes(chunk) {
      const reason = input.push(chunk);
      if (reason) finish(reason);
    },
    end(reason) {
      let selected: Readonly<Error> | undefined;
      try {
        selected = input.remoteEnd(reason ?? new MqttError('ERR_MQTT_TRANSPORT', name + ' connection closed'));
      } finally {
        finish(selected ?? input.reason);
      }
    },
    fail(error) {
      try {
        input.retire('error', error);
      } finally {
        // A broken transport is closed even when a graceful close already owns the input.
        finish(input.reason ?? error);
      }
    },
  };

  try {
    if (isAborted()) throw abortReason();
    const connectBy = performance.now() + connectTimeoutMs;
    const timer = setTimeout(() => {
      const reason = new MqttError('ERR_MQTT_TIMEOUT', name + ' connection timed out');
      release();
      teardown(input.retire('error', reason) ?? reason);
    }, connectTimeoutMs);
    try {
      writer = await transport.open(inbound, { signal: opening.signal, timeoutMs, maxPacketBytes: input.maxPacketBytes });
    } catch (error) {
      throw input.reason ?? transportFailure(error, name + ' open failed');
    } finally {
      clearTimeout(timer);
    }
    const opened = writer;
    let encodePacket =
      inboundAliasMaximum === 0 ? encodeFrame : encodeWithInboundTopicAliasMaximum.bind(undefined, inboundAliasMaximum);
    const nativeDrain = new NativeDrain((length) => {
      const size = length + (opened.frameOverhead?.(length) ?? 0);
      if (!allowsNativeWrite(writeLimits, 0, size, 'publication')) throw writeBudgetExceeded(name, 'publication');
      const buffered = opened.bufferedBytes;
      if (!Number.isSafeInteger(buffered) || buffered < 0)
        throw new MqttError('ERR_MQTT_CAPACITY', name + ' invalid buffered byte count');
      return allowsNativeWrite(writeLimits, buffered, size, 'publication');
    }, opened.onDrain?.bind(opened));
    const fits = (length: number, traffic: WriteTraffic, spareBytes = 0): boolean => {
      const wireBytes = length + (opened.frameOverhead?.(length) ?? 0) + spareBytes;
      const allowed = allowsNativeWrite(writeLimits, opened.bufferedBytes, wireBytes, traffic);
      if (allowed || opened[flushNativeWrites] === undefined) return allowed;
      opened[flushNativeWrites]();
      return allowsNativeWrite(writeLimits, opened.bufferedBytes, wireBytes, traffic);
    };
    const allocate = platform.publicationFrames?.();
    let onSubscribeWrite: ((messageId: number) => void) | undefined;
    const sender = sessionOptions.session?.sender;
    // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async function allocates a second promise and a suspended call for every packet. docs/measurements.md#fewer-objects-per-publish records the cost.
    const send = (packet: ReadonlyDeep<ClientPacket>, wait?: boolean, topicBytes?: number): Promise<void> => {
      try {
        const bytes = encodePacket(packet, supportsSharedSubscriptions, allocate, topicBytes);
        const traffic = packet.cmd === 'publish' ? 'publication' : 'control';
        if (!fits(bytes.length, traffic) || (traffic === 'publication' && nativeDrain.busy)) {
          if (wait === true && traffic === 'publication') {
            // A function that uses `bytes` itself would cost every packet an object, not only the ones that wait.
            const delayed = bytes;
            return nativeDrain.defer(delayed.length, packet, async () => opened.write(delayed));
          }
          throw recordNativeBudgetFailure(packet, writeBudgetExceeded(name, traffic));
        }
        if (packet.cmd === 'subscribe') onSubscribeWrite?.(packet.messageId);
        // A custom transport written in JavaScript can return something other than a promise.
        if (packet.cmd !== 'connect') return Promise.resolve(opened.write(bytes));
        const connectBytes = bytes;
        const writeConnect = async (): Promise<void> => {
          try {
            if (sessionOptions.cleanStart) sessionOptions.session?.setCleanStartPending(true);
            await opened.write(connectBytes);
          } catch (cause) {
            // A failed CONNECT write must stop accepted input before the exchange unwinds.
            if (cause instanceof Error) input.retire('error', cause);
            else input.detachCore();
            throw cause;
          }
        };
        return writeConnect();
      } catch (reason) {
        return rejected(reason);
      }
    };
    // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async function allocates a second promise and a suspended call for every QoS 0 publish. docs/measurements.md#forwarded-and-async-promises records the cost.
    const sendPublish = (
      topic: string,
      topicBytes: number,
      payload: string | ReadonlyBytes,
      payloadBytes: number,
    ): Promise<void> => {
      try {
        const bytes = encodeQosZeroPublish(topic, topicBytes, payload, payloadBytes, allocate);
        if (!fits(bytes.length, 'publication') || nativeDrain.busy) throw writeBudgetExceeded(name, 'publication');
        return Promise.resolve(opened.write(bytes));
      } catch (reason) {
        // As in `send`, a refused write settles later, so the publication keeps its place until then.
        return rejected(reason);
      }
    };
    const packets: PacketTransport<Bytes> = {
      nativeDrain,
      watchSubscribe(onWrite) {
        onSubscribeWrite = onWrite;
      },
      supportsSharedSubscriptions,
      sendPublish: sender ? undefined : sendPublish,
      acknowledgments: {
        room(entries, closing) {
          let count = entries.length;
          try {
            const spare = disconnectBytes + (opened.frameOverhead?.(disconnectBytes) ?? 0);
            for (; count > 0; count >>= 1) {
              const length = acknowledgmentBytes(entries, count);
              if (length <= joinedBytes && fits(length, 'control', spare)) break;
            }
            if (count === 0) {
              const single = fits(acknowledgmentBytes(entries, 1), 'control');
              if (closing()) return 0;
              if (!single) throw writeBudgetExceeded(name, 'control');
              count = 1;
            }
          } catch (reason) {
            if (closing()) return 0;
            throw reason;
          }
          // Reading the counter of a custom transport can end the connection.
          return forcedClose === undefined ? count : 0;
        },
        // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async method allocates a second promise and a suspended call for every read that brings a QoS 1 message. docs/measurements.md#one-read-buffer-and-one-promise-for-each-write records the cost.
        write(entries) {
          try {
            // A custom transport written in JavaScript can return something other than a promise.
            return Promise.resolve(opened.write(encodeAcknowledgments(entries, acknowledgmentBytes(entries, entries.length))));
          } catch (reason) {
            return rejected(reason);
          }
        },
      },
      send,
      listen(onPacket, onClose, onProtocolError) {
        return input.listen(onPacket, onClose, onProtocolError);
      },
      async close(force) {
        input.detachCore();
        try {
          if (force === true) {
            release();
            await forceClose(opened);
          } else {
            if (forcedClose === undefined) await opened.close(false);
            if (forcedClose !== undefined) await forcedClose;
          }
        } finally {
          release();
        }
      },
    };
    const acceptConnection =
      aliasMaximum === 0 && inboundAliasMaximum === 0
        ? undefined
        : (connection: ReadonlyDeep<ConnectionInfo>) => {
            const maximum = Math.min(connection.topicAliasMaximum, aliasMaximum);
            encodePacket = encodeFrame;
            if (maximum === 0) return;
            const aliases = new OutboundTopicAliases(maximum);
            // Later frames can already use the alias, also frames that the writer took during the write of the binding.
            // Without the binding the broker would answer them with a Protocol Error or route them to the topic that the
            // alias named before (MQTT 5 section 3.3.2.3.4), so the connection ends.
            const bindingFailed = async (cause: unknown): Promise<never> => {
              inbound.fail(transportFailure(cause, name + ' write failed'));
              return rejected(cause);
            };
            // The same rules as the publish case of `send` below, for the direct QoS 0 path of `sendPublish`.
            if (packets.sendPublish !== undefined)
              // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async function allocates a second promise and a suspended call for every QoS 0 publish. docs/measurements.md#forwarded-and-async-promises records the cost.
              packets.sendPublish = (topic, topicBytes, payload, payloadBytes) => {
                try {
                  const bound = aliases.lookup(topic);
                  if (bound === undefined) {
                    const id = nativeDrain.busy ? 0 : aliases.nextBindingId(topic, topicBytes);
                    // The three alias bytes can take a frame over a limit that the plain frame meets.
                    if (id !== 0 && qosZeroBindingFits(topicBytes, payloadBytes, connection.maximumPacketSize)) {
                      const binding = encodeQosZeroAliasPublish(topic, topicBytes, payload, payloadBytes, id, allocate);
                      if (fits(binding.length, 'publication') && !nativeDrain.busy && aliases.boundTo(topic) === undefined) {
                        aliases.commitBinding(topic, id);
                        try {
                          return Promise.resolve(opened.write(binding)).catch(bindingFailed);
                        } catch (cause) {
                          return bindingFailed(cause);
                        }
                      }
                    }
                    return sendPublish(topic, topicBytes, payload, payloadBytes);
                  }
                  const bytes = encodeQosZeroAliasPublish(undefined, 0, payload, payloadBytes, bound, allocate);
                  const fitting = fits(bytes.length, 'publication');
                  if (aliases.boundTo(topic) !== bound) return sendPublish(topic, topicBytes, payload, payloadBytes);
                  if (!fitting || nativeDrain.busy) throw writeBudgetExceeded(name, 'publication');
                  return Promise.resolve(opened.write(bytes));
                } catch (reason) {
                  return rejected(reason);
                }
              };
            // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async function allocates a second promise and a suspended call for every packet. docs/measurements.md#forwarded-and-async-promises records the cost.
            packets.send = (packet, wait, topicBytes) => {
              if (packet.cmd !== 'publish') return send(packet, wait, topicBytes);
              try {
                const { topic } = packet;
                const bound = aliases.lookup(topic);
                if (bound === undefined) {
                  // Deferred writes were encoded with the table as it was, so no binding starts while they wait.
                  const id = nativeDrain.busy ? 0 : aliases.nextBindingId(topic, topicBytes);
                  const binding =
                    id === 0 ? undefined : encodePublishBinding(packet, id, connection.maximumPacketSize, allocate, topicBytes);
                  // `fits` can run adapter code that publishes. The table takes the binding only after it, and not when that
                  // code left a deferred write, which would then follow the binding, or bound the topic itself.
                  if (
                    binding !== undefined &&
                    fits(binding.length, 'publication') &&
                    !nativeDrain.busy &&
                    aliases.boundTo(topic) === undefined
                  ) {
                    aliases.commitBinding(topic, id);
                    try {
                      return Promise.resolve(opened.write(binding)).catch(bindingFailed);
                    } catch (cause) {
                      return bindingFailed(cause);
                    }
                  }
                }
                let bytes =
                  bound === undefined
                    ? encodeFrame(packet, false, allocate, topicBytes)
                    : encodePublishWithBoundAlias(packet, bound, allocate);
                let fitting = fits(bytes.length, 'publication');
                // `fits` can run adapter code that publishes and moves the alias to another topic. The broker uses the
                // latest binding of an alias (MQTT 5 section 3.3.2.3.4), so the frame then names its topic.
                if (bound !== undefined && aliases.boundTo(topic) !== bound) {
                  bytes = encodeFrame(packet, false, allocate, topicBytes);
                  fitting = fits(bytes.length, 'publication');
                }
                if (!fitting || nativeDrain.busy) {
                  if (wait !== true) throw recordNativeBudgetFailure(packet, writeBudgetExceeded(name, 'publication'));
                  const delayed = bytes;
                  return nativeDrain.defer(delayed.length, packet, async () => opened.write(delayed));
                }
                return Promise.resolve(opened.write(bytes));
              } catch (reason) {
                return rejected(reason);
              }
            };
          };
    // If the transport ended or failed while it opened, `listen` reports that at once and the session fails before it writes.
    try {
      const client = await connectPortable(
        sender ? { ...packets, send: sender.wrap(packets, nativeDrain, opened.write.bind(opened)) } : packets,
        {
          clientId,
          username,
          password,
          will,
          keepAlive,
          receiveMaximum,
          maximumPacketSize: maxPacketBytes,
          ...sessionOptions,
          createAuthentication,
          createDelivery,
          onSessionState,
          toBytes: platform.bytes,
          onMessage,
          onDiagnostic,
          onSessionEnd,
          ...publicationLimits,
          ...subscriptionLimits,
          connectTimeoutMs: Math.max(1, Math.ceil(connectBy - performance.now())),
          timeoutMs,
          handlerTimeoutMs,
        },
        acceptConnection,
      );
      if (isAborted()) throw abortReason();
      return client;
    } catch (error) {
      // The session's error is the outcome; a failing close must not replace it.
      await packets.close(true).catch(() => {});
      throw error;
    }
  } catch (error) {
    input.detachCore();
    release();
    // The open failed before a client held the lease, or the client released it already.
    sessionOptions.session?.release()?.catch(() => {});
    throw error;
  }
}
