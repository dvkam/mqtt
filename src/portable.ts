import { joinAcknowledgments } from './acknowledgments.js';
import { handlerFailures, type CreateDelivery, type DeliveryOrder, type Ready } from './deliveryBinding.js';
import type { AuthenticationFlow, AuthHost, ReauthenticateOptions } from './authBinding.js';
import {
  notifyObserver,
  packetReceiver,
  packetSender,
  reportPacket,
  type ClientDiagnostic,
  type DiagnosticObserver,
} from './diagnostics.js';
import { endingFailure, invalidOption, MqttError, transportFailure } from './mqttError.js';
import { ProtocolInputError } from './protocolInputError.js';
import type { PublishMessage } from './messageProperties.js';
import type { BrokerPacket, ClientPacket } from './wireCodec.js';
import type { BytePlatform } from './bytePlatform.js';
import type {
  ClientSession,
  ConnectionInfo,
  DisconnectOptions,
  PublishOptions,
  PublishResult,
  QosOneMessage,
  QosTwoMessage,
  SessionEnd,
  SessionEndObserver,
  SessionStatus,
  SubscribeOptions,
  SubscribeResult,
  MessageHandler,
  UncertainPublication,
  UnsubscribeResult,
} from './session.js';
import { topicNameBytes, validateTopic } from './util/validateTopic.js';
import { resolveConnectTimeout, resolveTimeout } from './timeout.js';
import { isAbortSignal } from './util/signal.js';
import { rejected } from './util/rejected.js';
import { capturePublication, type OutgoingPublication } from './publication.js';
import type { NativeDrain } from './nativeDrain.js';
import { PublicationAdmission, type PublicationLimits } from './publicationAdmission.js';
import { SubscriptionExchanges, type SubscriptionLimits } from './subscriptionExchanges.js';
import { batchSubscribeOutcomes, subscriptionFlagsProblem, type BatchSubscribeOutcome } from './subscriptionFlags.js';
import { PacketIdentifiers } from './packetIdentifiers.js';
import { OutboundQosOne, type Resumed } from './outboundQosOne.js';
import { FifoQueue } from './fifoQueue.js';
import { inboundQosTwo, type InboundQosTwo } from './inboundQosTwo.js';
import { Operations, type DeadlineOwner } from './operations.js';
import { QosZeroWrites } from './qosZeroWrites.js';
import { isPubackReason } from './pubackReason.js';
import { takeNativeBudgetFailure } from './nativeWriteBudget.js';
import type { WillMessage } from './will.js';
import { copyUserProperties } from './userProperties.js';
import { bindSessionState, subscriptionQos, type SessionLease, type SessionState, type StoredExchange } from './sessionState.js';
import {
  deliverTo,
  routeTarget,
  SubscriptionRoutes,
  type Route,
  type RouteChange,
  type RouteTarget,
  type SessionRoutes,
} from './subscriptionRoutes.js';
import type { ReadonlyDeep } from './util/bytes.js';

export type { ClientDiagnostic, DiagnosticObserver } from './diagnostics.js';
export type { SessionEnd, SessionEndObserver } from './session.js';
export { ProtocolInputError } from './protocolInputError.js';
export type { ProtocolInputCode } from './protocolInputError.js';
export type { BrokerPacket, ClientPacket } from './wireCodec.js';
export type { MessageProperties, PublishMessage } from './messageProperties.js';
export type { QosOneMessage, QosTwoMessage } from './session.js';

/** What a transport delivers: the codec's broker packets and received messages with `Bytes` payloads. */
export type ReceivedPacket<Bytes extends Uint8Array = Uint8Array> =
  | Exclude<BrokerPacket, { cmd: 'publish' }>
  | PublishMessage<Bytes>
  | QosOneMessage<PublishMessage<Bytes>>
  | QosTwoMessage<PublishMessage<Bytes>>;

export type AcknowledgedMessage<Bytes extends Uint8Array> =
  | QosOneMessage<PublishMessage<Bytes>>
  | QosTwoMessage<PublishMessage<Bytes>>;
type QosTwoControl = Extract<BrokerPacket, { cmd: 'pubrec' | 'pubrel' | 'pubcomp' }>;

export interface PacketTransport<Bytes extends Uint8Array = Uint8Array> {
  /** Whether this adapter can encode shared filters. Broker capabilities are separate. */
  readonly supportsSharedSubscriptions?: boolean;
  /** Write `packet`. The built-in adapters record a write-budget refusal against this same object. */
  send(packet: ClientPacket, wait?: boolean, topicBytes?: number): Promise<void>;
  /**
   * Writes several PUBACKs in one piece. An entry is a Packet Identifier, negative for a refusal. Without this field each
   * PUBACK goes through `send`.
   */
  readonly acknowledgments?: {
    /**
     * How many of the first entries fit into the write budget in front of a DISCONNECT. When none does, `closing` gives 0,
     * and otherwise a single PUBACK may use the space for the DISCONNECT. Throws when that does not fit either. `closing`
     * is a function, because reading the counter of a custom transport can end the session.
     */
    readonly room: (entries: readonly number[], closing: () => boolean) => number;
    /** Writes the entries that `room` admitted in the same turn. Does not throw. */
    readonly write: (entries: readonly number[]) => Promise<void>;
  };
  readonly nativeDrain?: Pick<NativeDrain, 'ready' | 'watch' | 'stop'>;
  /**
   * Call `onWrite` when the write of a SUBSCRIBE starts, after the write budget admitted it. The broker cannot have a
   * SUBSCRIBE before that, so its handler gets no message. Without this method the client assumes that `send` writes.
   */
  watchSubscribe?(onWrite: (messageId: number) => void): void;
  listen(
    onPacket: (packet: ReceivedPacket<Bytes>) => void,
    // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. A transport's close listener receives `error` as its own and may write its message (`PacketErrorMessageIsWritable` in test/types/mutable-contracts.ts). A read-only parameter type in this public declaration would be false.
    onClose: (error: Error) => void,
    /** Report a decoder rejection while the transport can still write DISCONNECT. */
    onProtocolError?: (error: Readonly<Error & { reasonCode: number }>) => void,
  ): () => void;
  /** Forced closure must promptly release pending I/O and settle. */
  close(force?: boolean): Promise<void>;
}

export interface PortableOptions<Bytes extends Uint8Array = Uint8Array> extends PublicationLimits, SubscriptionLimits {
  clientId: string;
  createDelivery?: CreateDelivery;
  createAuthentication?: (host: AuthHost) => AuthenticationFlow;
  username?: string;
  password?: Uint8Array;
  will?: WillMessage;
  /** Defaults to true. */
  cleanStart?: boolean;
  /** Seconds, sent as the CONNECT Session Expiry Interval when set. */
  sessionExpiryInterval?: number;
  /**
   * The CONNECT Keep Alive in seconds, an integer from 0 to 65,535. 0 disables automatic PINGREQ unless the broker
   * sends a positive Server Keep Alive in CONNACK. Defaults to 60. A positive value also limits the wait for CONNACK.
   */
  keepAlive?: number;
  /**
   * How many QoS 1 and QoS 2 publications the broker may send before the client acknowledged them, an integer from 1 to
   * 65,535. The client sends it as the CONNECT Receive Maximum. By default handlers run one at a time in arrival order.
   * Waiting and running messages stay in memory. They can take `receiveMaximum` times `maxPacketBytes`, which is
   * 16 MiB with the defaults of both. Defaults to 16.
   */
  receiveMaximum?: number;
  /** The largest packet the transport accepts, sent as the CONNECT Maximum Packet Size. Without it CONNECT has none. */
  maximumPacketSize?: number;
  /**
   * The lease on the state that keeps unfinished QoS 1 and QoS 2 exchanges across connections. The client releases it
   * when the connection ends.
   */
  session?: SessionLease;
  onSessionState?: (state: SessionState) => void;
  /** How this platform hands bytes to the application. Subscription handlers need it. */
  toBytes?: BytePlatform<Bytes>['bytes'];
  /**
   * How long a connection attempt may take in milliseconds, an integer from 1 to 2,147,483,647. It covers opening the
   * transport, with DNS, TLS and the WebSocket handshake, and the wait for CONNACK. Defaults to 30,000.
   */
  connectTimeoutMs?: number;
  /**
   * How long one operation of an open session may take in milliseconds, an integer from 1 to 2,147,483,647. The limit
   * covers a write and the wait for the broker's answer. It does not cover a message handler. Defaults to 3,000.
   */
  timeoutMs?: number;
  /**
   * How long a handler may take for one QoS 1 or QoS 2 message in milliseconds, an integer from 1 to 2,147,483,647. A
   * handler that takes longer ends the session with `ERR_MQTT_TIMEOUT`, and the broker can deliver the message again.
   * Without a value a handler has no limit. The wait for a handler slot does not count.
   */
  handlerTimeoutMs?: number;
  onDiagnostic?: DiagnosticObserver;
  onSessionEnd?: SessionEndObserver;
  /**
   * Receives each message that no subscription handler takes, at every QoS. A QoS 1 or QoS 2 subscription needs it
   * unless it has its own handler. The client acknowledges these messages after the handlers fulfill.
   * By default the client calls the handler for one such message at a time. It does not wait for the handler at QoS 0.
   * A handler that throws or rejects ends the session at every QoS.
   *
   * Without any handler for a message, the client refuses it at QoS 1 with reason code 0x83 in PUBACK, accepts and drops
   * it at QoS 2, and drops it at QoS 0. `onDiagnostic` reports all three. The session goes on, and the broker does not
   * send the message again.
   */
  onMessage?: MessageHandler<Bytes>;
}

/**
 * Implementation specific error: "The PUBLISH is valid but the receiver is not willing to accept it" (MQTT 5 section
 * 3.4.2.1, and the same for PUBREC in section 3.5.2.1).
 */
export const unhandledReason = 0x83;

/**
 * Where a QoS 2 publication of this connection is. `received` waits for its PUBREC, `acknowledged` for its PUBREL and
 * `released` for the write of its PUBCOMP.
 */
type InboundExchange = 'received' | 'acknowledged' | 'released';

/** Whether the option `onMessage` holds a handler. A value that is neither undefined nor a function is an invalid argument. */
export function hasHandler(handler: unknown): boolean {
  if (handler === undefined) return false;
  if (typeof handler === 'function') return true;
  throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT onMessage must be a function');
}

/** Validate and capture CONNECT Keep Alive in seconds, defaulting to 60. */
export function resolveKeepAlive(value: unknown): number {
  if (value === undefined) return 60;
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 0 || value > 65_535)
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT keepAlive must be an integer from 0 to 65535');
  return value === 0 ? 0 : value;
}

/**
 * Validate and capture CONNECT Receive Maximum. Without a value MQTT 5 section 3.1.2.11.3 makes the broker assume 65,535,
 * so the client names its default. 16 keeps a connection with delay busy and bounds the messages that wait in memory. It
 * is below what common brokers have in flight for one client, which is 20 for Mosquitto and 32 for EMQX.
 */
export function resolveReceiveMaximum(value: unknown): number {
  if (value === undefined) return 16;
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 1 || value > 65_535)
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT receiveMaximum must be an integer from 1 to 65535');
  return value;
}

function disconnectReason(value: unknown): DisconnectOptions['reasonCode'] {
  if (value === undefined || value === 0 || value === 4) return value;
  throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Unsupported MQTT disconnect reason code');
}

function connackRefusal(
  {
    reasonCode,
    reasonString,
    userProperties,
    serverReference,
  }: Readonly<Pick<Connack, 'reasonCode' | 'reasonString' | 'userProperties' | 'serverReference'>>,
  hasWill: boolean,
): MqttError {
  let message = 'MQTT connection refused with reason code ' + String(reasonCode);
  if (hasWill && reasonCode === 0x9a) message = 'MQTT broker does not support a retained Will';
  if (hasWill && reasonCode === 0x9b) message = 'MQTT broker does not support the requested Will QoS';
  return new MqttError('ERR_MQTT_REFUSED', message, { reasonCode, reasonString, userProperties, serverReference });
}
type Connack = Extract<BrokerPacket, { cmd: 'connack' }>;
type Acknowledgment =
  | Readonly<{ cmd: 'connack'; connection: ConnectionInfo; resends: (() => readonly StoredExchange[]) | undefined }>
  | Readonly<{ cmd: 'connack'; error: string }>
  | Readonly<{ cmd: 'pingresp' }>;

interface KeepAlive {
  readonly idleLimitMs: number;
  readonly checkMs: number;
  checkedAt: number;
  /** No write completed between this time and the last check. */
  idleSince: number;
  timer?: ReturnType<typeof setTimeout> | number;
}

/** A QoS 0 publication that waits for the resends. */
interface WaitingWrite {
  readonly write: () => void;
  readonly fail: (error: Readonly<Error>) => void;
}

class PortableClient<Bytes extends Uint8Array> {
  private readonly transport: PacketTransport<Bytes>;
  private readonly sendPacket: PacketTransport<Bytes>['send'];
  private releaseTurn?: Promise<void>;
  // The drain can wait for a reply that already needs a commit without waiting for any handler.
  private durableTurns?: { delivery: Promise<void> | undefined };
  private readonly onDiagnostic: DiagnosticObserver | undefined;
  private readonly onSessionEnd: SessionEndObserver | undefined;
  private readonly options: PortableOptions<Bytes>;
  private readonly clientId: string;
  private readonly authentication?: AuthenticationFlow;
  private refreshAuthentication?: (interval?: number) => void;
  private readonly will: WillMessage | undefined;
  private readonly cleanStart: boolean;
  private readonly keepAliveSeconds: number;
  private session: SessionLease | undefined;
  // The last commit of a session state that makes its changes durable, from the release of the lease.
  private released?: Promise<void>;
  private resending?: Promise<unknown>;
  // Set while resends are unwritten: `unwritten` counts them, and `waiting` holds the QoS 0 publications that wait for
  // them. New QoS 1 and QoS 2 publications wait in the OutboundQosOne queue instead.
  private resendPhase?: { readonly waiting: WaitingWrite[]; unwritten: number };
  // Set once DISCONNECT is about to be written or the session ended. No resend or waiting write goes out after it.
  private writesEnded?: Error;
  private pendingAck?: (packet: Acknowledgment) => void;
  private keepAlive?: KeepAlive;
  // Whether a write completed since the last Keep Alive check. `qosZeroWrites` has the flag of the QoS 0 writes.
  private wrote = false;
  // When the last PINGREQ write completed. A late check must not take the PINGREQ of a moment ago for an overdue one.
  private pingAt = 0;
  private automaticPing?: Promise<void>;
  readonly operations: Operations;
  private failure?: Error;
  private closing?: Promise<void>;
  private drainingPublications = false;
  private forcedClose?: Promise<void>;
  private readonly unlisten: (() => void) | undefined;
  private readonly subscriptions: SubscriptionExchanges;
  private readonly identifiers = new PacketIdentifiers();
  private outbound?: OutboundQosOne<OutgoingPublication>;
  private activation: 'opening' | 'accepted' | 'active' = 'opening';
  private retainAvailable = true;
  private subscriptionQos?: Pick<SessionLease, 'requested' | 'answered' | 'granted' | 'deliveryQos'>;
  private maximumQos: 0 | 1 | 2 = 2;
  private connackReceived = false;
  private readonly receiveMaximum: number;
  // The inbound publications that hold a place in the Receive Maximum. A QoS 1 publication leaves when its PUBACK is
  // submitted, and a QoS 2 publication when its PUBCOMP is.
  private inboundOutstanding = 0;
  private readonly delivery?: DeliveryOrder<Bytes>;
  readonly acknowledgments = joinAcknowledgments({
    busy: () => this.inboundUnsettled > 0,
    room: (entries) =>
      this.transport.acknowledgments?.room(entries, () => this.closing !== undefined || this.failure !== undefined) ?? 1,
    // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async function allocates a second promise and a suspended call for every read that brings a QoS 1 message. docs/measurements.md#one-read-buffer-and-one-promise-for-each-write records the cost.
    write: (entries) => this.operations.time(() => this.submitAcknowledgments(entries), 'inbound-publish'),
    wrote: () => {
      this.wrote = true;
    },
    resume: () => {
      this.advanceInbound();
    },
    fail: (reason) => {
      this.failInbound(reason);
    },
  });
  // In serial mode a handler starts only after all earlier handlers, PUBREC writes and PUBCOMP writes settle.
  // Both modes order PUBACK and PUBREC by arrival (MQTT-4.6.0-2 and MQTT-4.6.0-3).
  private inboundUnsettled = 0;
  // The publications that wait for their handler, in arrival order.
  private readonly inboundQueue = new FifoQueue<AcknowledgedMessage<Bytes>>();
  // The subscription handlers of the publications that wait or whose delivery has not started, chosen when they arrived.
  private readonly inboundRoutes = new Map<object, readonly Route[]>();
  // The subscription handlers of the session. A session state shares its own, so they outlive the connection.
  private routes: SessionRoutes;
  private subscriptionIdentifiers = true;
  private wildcardSubscriptions = true;
  private sharedSubscriptions = true;
  // The QoS 2 publications of this connection that hold a place in the Receive Maximum, by Packet Identifier.
  private readonly inboundExchanges = new Map<number, InboundExchange>();
  // The inbound QoS 2 publications whose exchange has not ended. A session state shares its own, so they outlive the
  // connection.
  private inbound?: InboundQosTwo;
  // The handler for the messages that no subscription handler takes.
  private readonly onMessage: MessageHandler<Bytes> | undefined;
  private readonly timeoutMs: number;
  private readonly connectTimeoutMs: number;
  /** Rejects the CONNECT exchange when the session ends. */
  private endAttempt?: (reason: Readonly<Error>) => void;
  // Set when the application limits its handlers.
  private readonly handlers: Operations | undefined;
  private readonly publications: PublicationAdmission;
  private readonly qosZeroWrites: QosZeroWrites;

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The client calls `send`, `listen` and `close` on `transport`, which write to and end the connection, and it calls the methods of `options.session`, which change the stored session. Read-only parameter types would be false for both.
  constructor(transport: PacketTransport<Bytes>, options: PortableOptions<Bytes>) {
    this.timeoutMs = resolveTimeout(options.timeoutMs);
    this.connectTimeoutMs = resolveConnectTimeout(options.connectTimeoutMs);
    this.keepAliveSeconds = resolveKeepAlive(options.keepAlive);
    this.receiveMaximum = resolveReceiveMaximum(options.receiveMaximum);
    this.publications = new PublicationAdmission(options);
    this.publications.nativeDrain = transport.nativeDrain;
    this.qosZeroWrites = new QosZeroWrites(this.timeoutMs, () => {
      void this.abort(new MqttError('ERR_MQTT_TIMEOUT', 'MQTT operation timed out')).catch(() => {});
    });
    this.operations = new Operations(this.timeoutMs, (deadlineOwner) => {
      this.operationExpired(deadlineOwner);
    });
    if (options.handlerTimeoutMs !== undefined)
      this.handlers = new Operations(resolveTimeout(options.handlerTimeoutMs), () => {
        // The drain deadline owns shutdown. A handler can itself be waiting for disconnect().
        if (this.closing) return;
        void this.abort(new MqttError('ERR_MQTT_TIMEOUT', 'MQTT message handler timed out')).catch(ignore);
      });
    this.subscriptions = new SubscriptionExchanges(options, this.identifiers);
    transport.watchSubscribe?.((messageId) => {
      this.subscriptions.sent(messageId);
    });
    this.transport = transport;
    this.onDiagnostic = options.onDiagnostic;
    this.onSessionEnd = options.onSessionEnd;
    const send = packetSender(transport, this.onDiagnostic);
    this.sendPacket =
      transport.watchSubscribe === undefined
        ? async (packet, wait) => {
            if (packet.cmd === 'subscribe') this.subscriptions.sent(packet.messageId);
            await send(packet, wait);
          }
        : send;
    this.options = options;
    this.clientId = options.clientId;
    this.will = options.will;
    this.cleanStart = options.cleanStart ?? true;
    this.session = options.session;
    // Only a session state that makes its changes durable has `commit`. Every other session keeps the packet writer as it
    // is. A PUBCOMP can follow a CONNACK before open() continues, so the wrapper is in place before the CONNECT.
    if (this.session?.commit !== undefined) this.sendPacket = this.sendDurably(this.sendPacket);
    this.authentication = options.createAuthentication?.({
      clientId: this.clientId,
      timeoutMs: this.timeoutMs,
      maxPacketBytes: options.maximumPacketSize ?? 1024 * 1024,
      send: this.sendPacket,
      writing: () => {
        if (this.failure || this.closing) throw this.failure ?? closingError();
        this.refreshAuthentication?.();
      },
      wrote: () => {
        this.wrote = true;
      },
      fail: (error, code) => {
        const started = this.activation !== 'opening' || this.pendingAck !== undefined;
        void this.abort(error, started && !this.writesEnded && this.publications.packetLimit >= 3 ? code : undefined).catch(ignore);
      },
    });
    this.delivery = options.createDelivery?.<Bytes>(this);
    this.onMessage = options.onMessage;
    this.inbound = options.session?.inbound;
    this.routes = options.session?.routes ?? new SubscriptionRoutes();
    const receive = (packet: ReceivedPacket<Bytes>, replay = false): void => {
      if (this.failure) return;
      if (packet.cmd === 'connack') {
        try {
          this.receiveConnack(packet);
        } catch (cause) {
          void this.abort(
            cause instanceof Error ? cause : new MqttError('ERR_MQTT_PROTOCOL', 'Invalid MQTT connection metadata', { cause }),
          ).catch(() => {});
        }
        return;
      }
      if (packet.cmd === 'disconnect') {
        void this.abort(
          new MqttError('ERR_MQTT_BROKER_DISCONNECT', 'MQTT broker disconnected', {
            reasonCode: packet.reasonCode ?? 0,
            reasonString: packet.reasonString,
            userProperties: packet.userProperties,
            serverReference: packet.serverReference,
          }),
        ).catch(() => {});
        return;
      }
      if (packet.cmd === 'auth') {
        if (this.authentication === undefined) this.rejectProtocolInput(new ProtocolInputError('Unexpected MQTT AUTH', 0x82));
        else this.authentication.receive(packet);
        return;
      }
      if (!replay && this.authentication?.hold) {
        this.authentication.hold(packet, () => {
          receive(packet, true);
        });
        return;
      }
      if (packet.cmd === 'suback' || packet.cmd === 'unsuback') {
        if (this.activation === 'opening') {
          this.rejectBeforeConnack(packet.cmd);
          return;
        }
        try {
          const code = this.subscriptions.accept(packet);
          if (code !== undefined)
            this.rejectProtocolInput(new ProtocolInputError('Invalid MQTT subscription acknowledgment', code));
        } catch (cause) {
          void this.abort(
            cause instanceof Error ? cause : new MqttError('ERR_MQTT_PROTOCOL', 'Invalid MQTT subscription metadata', { cause }),
          ).catch(() => {});
        }
        return;
      }
      if (packet.cmd === 'puback') {
        const { messageId, reasonCode: code } = packet;
        if (!Number.isInteger(messageId) || messageId < 1 || messageId > 65_535) {
          void this.abort(new MqttError('ERR_MQTT_PROTOCOL', 'Invalid PUBACK packet identifier')).catch(() => {});
          return;
        }
        if (!isPubackReason(code)) {
          void this.abort(new MqttError('ERR_MQTT_PROTOCOL', 'Invalid PUBACK reason code')).catch(() => {});
          return;
        }
        const matched = this.outbound?.accept(messageId, code, packet);
        if (matched !== undefined) this.session?.settle(messageId, code, matched === 'resent');
        else if (this.activation === 'opening') this.rejectBeforeConnack(packet.cmd);
        return;
      }
      if (packet.cmd === 'pingresp') {
        if (this.activation === 'opening') this.rejectBeforeConnack(packet.cmd);
        else this.pendingAck?.(packet);
        return;
      }
      if (packet.cmd !== 'publish') {
        this.receiveQosTwoControl(packet);
        return;
      }
      // A resumed delivery can still need its PUBREC. New messages stay with the broker for the next resume.
      if (
        this.closing &&
        (this.writesEnded || packet.qos !== 2 || !packet.dup || this.inbound?.phase(packet.messageId) === undefined)
      )
        return;
      if (packet.qos === 0) {
        if (this.activation === 'opening') this.rejectBeforeConnack(packet.cmd);
        else this.routeQosZero(packet);
        return;
      }
      if (this.activation === 'opening') {
        this.rejectBeforeConnack(packet.cmd);
        return;
      }
      if (packet.qos > this.maximumQos && packet.qos > (this.subscriptionQos?.deliveryQos() ?? 0)) {
        // MQTT 5 section 3.3.4 limits this check to unsolicited messages. Even a pending subscription can match.
        this.rejectProtocolInput(
          new ProtocolInputError('Inbound QoS ' + String(packet.qos) + ' PUBLISH exceeds the broker Maximum QoS', 0x9b),
        );
        return;
      }
      const { messageId, dup } = packet;
      if (!Number.isInteger(messageId) || messageId < 1 || messageId > 65_535 || typeof dup !== 'boolean') {
        void this.abort(new MqttError('ERR_MQTT_PROTOCOL', 'Invalid inbound QoS ' + String(packet.qos) + ' PUBLISH')).catch(
          () => {},
        );
        return;
      }
      this.receiveQosOne({ ...packet, messageId, dup });
    };
    this.unlisten = transport.listen(
      packetReceiver(receive, this.onDiagnostic, () => this.failure === undefined),
      (error: Readonly<Error>) => {
        this.fail(error);
      },
      this.rejectProtocolInput.bind(this),
    );
    if (this.failure) {
      try {
        this.unlisten();
      } catch {
        // A synchronous close already owns the opening result.
      }
    }
  }

  private routeQosZero(packet: PublishMessage<Bytes>): void {
    const handler = this.onMessage;
    const routes = this.matchRoutes(packet);
    if (routes === undefined && handler === undefined) {
      this.reportUnhandled({ kind: 'dropped', qos: 0 });
      return;
    }
    // A void callback can return a value such as the length from list.push(message). Observe rejected promises without
    // making the next QoS 0 message wait or allocating a promise for the usual undefined result.
    try {
      const delivery: unknown = routes === undefined ? handler?.(packet) : deliverTo(routes, packet);
      if (delivery !== null && (typeof delivery === 'object' || typeof delivery === 'function'))
        void Promise.resolve(delivery).catch(this.failHandler.bind(this));
    } catch (reason) {
      this.failHandler(reason);
      // Stop the decoder before diagnostics or another packet in the same input.
      throw reason;
    }
  }

  private receiveConnack(packet: ReadonlyDeep<Connack>): void {
    if (this.connackReceived) {
      this.rejectProtocolInput(new ProtocolInputError('Duplicate MQTT CONNACK', 0x82));
      return;
    }
    this.connackReceived = true;
    // MQTT-3.2.2-15 also limits a DISCONNECT that reports a protocol error in this CONNACK.
    const { maximumPacketSize } = packet;
    if (maximumPacketSize !== undefined) this.publications.limitPacketSize(maximumPacketSize);
    if (packet.sessionPresent && (this.cleanStart || packet.reasonCode !== 0)) {
      this.rejectProtocolInput(new ProtocolInputError('Unexpected MQTT Session Present', 0x82));
      return;
    }
    const { authenticationMethod, authenticationData } = packet;
    if (this.authentication === undefined && (authenticationMethod !== undefined || authenticationData !== undefined)) {
      this.rejectProtocolInput(new ProtocolInputError('Unexpected MQTT authentication properties', 0x82));
      return;
    }
    const { reasonCode } = packet;
    const pending = this.pendingAck;
    if (reasonCode !== 0) {
      if (this.cleanStart) this.session?.setCleanStartPending(false);
      if (pending !== undefined) this.fail(connackRefusal(packet, this.will !== undefined));
      return;
    }
    const { assignedClientIdentifier } = packet;
    if (
      (this.clientId === '' && assignedClientIdentifier === undefined) ||
      (assignedClientIdentifier !== undefined &&
        (typeof assignedClientIdentifier !== 'string' ||
          assignedClientIdentifier.length === 0 ||
          assignedClientIdentifier.length > 65_535 ||
          /[\uD800-\uDFFF]/u.test(assignedClientIdentifier) ||
          assignedClientIdentifier.includes('\u0000') ||
          new TextEncoder().encode(assignedClientIdentifier).byteLength > 65_535 ||
          (this.clientId !== '' && assignedClientIdentifier !== this.clientId)))
    ) {
      this.rejectProtocolInput(new ProtocolInputError('Invalid MQTT Assigned Client Identifier', 0x82));
      return;
    }
    if (pending === undefined || this.failure !== undefined) return;
    const { receiveMaximum = 65_535, maximumQoS }: { receiveMaximum?: number; maximumQoS?: unknown } = packet;
    if (!Number.isInteger(receiveMaximum) || receiveMaximum < 1 || receiveMaximum > 65_535) {
      pending({ cmd: 'connack', error: 'Invalid broker Receive Maximum' });
      return;
    }
    if (maximumQoS !== undefined && maximumQoS !== 0 && maximumQoS !== 1) {
      pending({ cmd: 'connack', error: 'Invalid broker Maximum QoS' });
      return;
    }
    // MQTT-3.2.2-15 forbids sending a packet over the limit. The client's PUBACK takes 4 bytes. One that refuses a message
    // takes 5, and only a client without `onMessage` refuses one.
    if (maximumPacketSize !== undefined && maximumPacketSize < (this.onMessage !== undefined || maximumQoS === 0 ? 4 : 5)) {
      pending({ cmd: 'connack', error: 'Unsupported broker Maximum Packet Size' });
      return;
    }
    const {
      sessionPresent,
      sessionExpiryInterval = this.options.sessionExpiryInterval ?? 0,
      retainAvailable = true,
      serverKeepAlive,
      topicAliasMaximum = 0,
      wildcardSubscriptionAvailable = true,
      subscriptionIdentifiersAvailable = true,
      sharedSubscriptionAvailable = true,
      responseInformation,
      serverReference,
      userProperties: properties,
    } = packet;
    const userProperties = copyUserProperties(properties);
    // oxlint-disable-next-line typescript/no-unnecessary-condition, typescript/strict-boolean-expressions -- Removing it would cost developer experience. The compiler narrowed `this.failure` to undefined at the check above, but a property read between the two checks can run a getter of a custom transport's packet, and that getter can retire the session. Without this check a retired session would report a connection. Reading every property before one check would remove it, which changes `receiveConnack`.
    if (this.failure) return;
    const connection = Object.freeze({
      ...(this.authentication ? { authenticationMethod: this.authentication.method } : {}),
      clientId: assignedClientIdentifier ?? this.clientId,
      sessionPresent,
      sessionExpiryInterval,
      receiveMaximum,
      maximumQos: maximumQoS ?? 2,
      retainAvailable,
      keepAlive: serverKeepAlive ?? this.keepAliveSeconds,
      serverKeepAlive: serverKeepAlive ?? 0,
      topicAliasMaximum,
      wildcardSubscriptionAvailable,
      subscriptionIdentifiersAvailable,
      sharedSubscriptionAvailable,
      ...(maximumPacketSize === undefined ? {} : { maximumPacketSize }),
      ...(responseInformation === undefined ? {} : { responseInformation }),
      ...(serverReference === undefined ? {} : { serverReference }),
      ...(userProperties === undefined ? {} : { userProperties }),
    });
    if (this.authentication) {
      this.refreshAuthentication?.(connection.keepAlive);
      this.authentication.verify(packet, () => {
        if (this.failure) return;
        try {
          this.acceptConnack(connection, pending);
        } catch (reason) {
          void this.abort(transportFailure(reason, 'Invalid MQTT connection metadata')).catch(ignore);
        }
      });
    } else this.acceptConnack(connection, pending);
  }

  private acceptConnack(connection: ReadonlyDeep<ConnectionInfo>, pending: (reply: Acknowledgment) => void): void {
    const { sessionExpiryInterval, maximumPacketSize } = connection;
    this.subscriptionIdentifiers = connection.subscriptionIdentifiersAvailable;
    // A PUBLISH can follow in this same chunk. Only now do we know the effective interval and the assigned identifier.
    if (this.session === undefined && sessionExpiryInterval > 0) {
      const session = bindSessionState().claim(connection.clientId);
      if (session instanceof MqttError) throw session;
      this.session = session;
      this.routes = session.routes;
      this.inbound = session.inbound;
    }
    const resumed = this.session?.resume(connection);
    if (resumed instanceof MqttError) {
      void this.abort(resumed, 0).catch(() => {});
      return;
    }
    if (this.session !== undefined) this.options.onSessionState?.(this.session.state);
    this.activation = 'accepted';
    this.maximumQos = connection.maximumQos;
    // A connection without stored state only needs to track subscriptions if the broker limits its Maximum QoS.
    this.subscriptionQos = this.session ?? (this.maximumQos < 2 ? subscriptionQos() : undefined);
    if (maximumPacketSize !== undefined) this.subscriptions.limitPacketSize(maximumPacketSize);
    pending({ cmd: 'connack', connection, resends: resumed === undefined ? undefined : () => resumed });
  }

  get sessionState(): SessionState | undefined {
    return this.session?.state;
  }

  async open(acceptConnection?: (connection: ReadonlyDeep<ConnectionInfo>) => void): Promise<ConnectionInfo> {
    let connectAt = performance.now();
    const deadline = connectAt + this.connectTimeoutMs;
    let timer: ReturnType<typeof setTimeout> | undefined;
    // The attempt has a timer of its own, because an operation with a shorter limit can start while the CONNECT write is
    // pending. No PINGREQ follows a CONNECT before its CONNACK, so MQTT-3.1.2-20 also limits the time that the CONNECT
    // takes.
    const limitConnect = (keepAlive: number): void => {
      clearTimeout(timer);
      const keepAliveMs = keepAlive * 1000;
      const idle = keepAliveMs > 0 && connectAt + keepAliveMs < deadline;
      const expires = idle ? connectAt + keepAliveMs : deadline;
      timer = setTimeout(
        () => {
          void this.abort(
            new MqttError(
              'ERR_MQTT_TIMEOUT',
              idle ? 'MQTT Keep Alive passed before the CONNECT finished' : 'MQTT connection timed out',
            ),
          ).catch(ignore);
        },
        Math.max(0, expires - performance.now()),
      );
    };
    const auth = this.authentication;
    limitConnect(auth ? 0 : this.keepAliveSeconds);
    let initial: Awaited<ReturnType<AuthenticationFlow['start']>> | undefined;
    if ((this.session?.beforeConnect || auth) && !this.failure) {
      // The connect timer and cancellation cover the disk write too. A late commit must never start CONNECT.
      const ended = new Promise<never>((_, reject) => {
        this.endAttempt = reject;
      });
      try {
        if (auth) initial = await Promise.race([auth.start(), ended]);
        if (this.session?.beforeConnect) await Promise.race([this.session.beforeConnect(), ended]);
      } catch (error) {
        clearTimeout(timer);
        throw error;
      } finally {
        this.endAttempt = undefined;
      }
    }
    if (auth) {
      this.refreshAuthentication = (interval) => {
        if (interval === undefined) connectAt = performance.now();
        limitConnect(interval ?? this.keepAliveSeconds);
      };
      this.refreshAuthentication();
      auth.connecting();
    }
    // Omit MQTT 5 default property values on CONNECT and Will (sections 3.1.2.11.2, 3.1.2.11.3, 3.1.3.2.2 and 3.1.3.2.3).
    const will =
      this.will !== undefined && (this.will.delayInterval === 0 || this.will.payloadFormatIndicator === 0)
        ? {
            ...this.will,
            delayInterval: this.will.delayInterval === 0 ? undefined : this.will.delayInterval,
            payloadFormatIndicator: this.will.payloadFormatIndicator === 0 ? undefined : this.will.payloadFormatIndicator,
          }
        : this.will;
    const reply = await this.exchange(
      {
        cmd: 'connect',
        ...initial,
        clientId: this.clientId,
        cleanStart: this.cleanStart,
        keepAlive: this.keepAliveSeconds,
        ...(this.options.sessionExpiryInterval === undefined || this.options.sessionExpiryInterval === 0
          ? {}
          : { sessionExpiryInterval: this.options.sessionExpiryInterval }),
        username: this.options.username,
        password: this.options.password,
        ...(will === undefined ? {} : { will }),
        ...(this.receiveMaximum === 65_535 ? {} : { receiveMaximum: this.receiveMaximum }),
        ...(this.options.maximumPacketSize === undefined ? {} : { maximumPacketSize: this.options.maximumPacketSize }),
      },
      (ack) => {
        if (ack.cmd !== 'connack') return false;
        // The CONNECT write can still be pending here, and the broker can set another Keep Alive.
        if ('connection' in ack) limitConnect(ack.connection.keepAlive);
        return true;
      },
    ).finally(() => {
      this.refreshAuthentication = undefined;
      clearTimeout(timer);
    });
    if (this.failure) throw this.failure;
    if (reply.cmd !== 'connack') throw new MqttError('ERR_MQTT_PROTOCOL', 'Expected CONNACK');
    if ('error' in reply) throw new MqttError('ERR_MQTT_PROTOCOL', reply.error);
    const { connection } = reply;
    const { receiveMaximum, keepAlive } = connection;
    this.retainAvailable = connection.retainAvailable;
    this.wildcardSubscriptions = connection.wildcardSubscriptionAvailable;
    this.sharedSubscriptions = connection.sharedSubscriptionAvailable;
    acceptConnection?.(connection);
    const transmit = this.transmitter(false);
    const release = this.releasePublication.bind(this);
    // A broker with Maximum QoS 0 still gets the PUBREL of a stored QoS 2 exchange that has its PUBREC.
    const outbound = new OutboundQosOne<OutgoingPublication>(
      receiveMaximum,
      this.identifiers,
      // A durable session has to commit the record before the write and a refusal before the caller learns of it.
      this.session?.commit === undefined ? transmit : this.transmitDurable(transmit),
      this.session?.commit === undefined ? release : this.releaseDurable(release),
      isQosTwo,
      this.session?.record,
      this.session?.commit === undefined ? this.writePublication.bind(this) : undefined,
    );
    this.outbound = outbound;
    const sender = this.session?.sender;
    // A session that this CONNACK started is a change of the state. It is durable before any packet follows the CONNACK, so
    // a restarted process does not continue the session that the broker replaced.
    if (this.session?.commit !== undefined) await this.commitStep('operation');
    const resumed = reply.resends?.();
    if (resumed !== undefined && resumed.length > 0) {
      const resends: Resumed<OutgoingPublication>[] = [];
      for (const [messageId, publication, released] of resumed) {
        const identifier = this.identifiers.claim(messageId);
        const phase = publication.qos && (released ? 'release' : 'publish');
        resends.push([publication, identifier, phase, this.publications.restore(publication)]);
      }
      this.resendPhase = { waiting: [], unwritten: resends.length };
      outbound.resume(resends, this.transmitter(true), sender?.maxInFlight);
    }
    this.activation = 'active';
    if (keepAlive > 0) this.startKeepAlive(keepAlive * 1000, connectAt);
    this.delivery?.activate();
    this.startInbound();
    const interrupted = this.reportConnection('active');
    if (interrupted) throw interrupted;
    sender?.activate(connection, this.publications, outbound, (error) => {
      void this.abort(error).catch(ignore);
    });
    return connection;
  }

  changeSubscription(topic: string, command: 'subscribe', options?: Readonly<SubscribeOptions<Bytes>>): Promise<SubscribeResult>;
  changeSubscription(topic: string, command: 'unsubscribe'): Promise<UnsubscribeResult>;
  async changeSubscription(
    topic: string,
    command: 'subscribe' | 'unsubscribe',
    options?: Readonly<SubscribeOptions<Bytes>>,
  ): Promise<SubscribeResult | UnsubscribeResult> {
    const results =
      command === 'subscribe'
        ? await this.changeSubscriptions([topic], 'subscribe', options)
        : await this.changeSubscriptions([topic], 'unsubscribe');
    const [first] = results;
    if (first === undefined) throw new MqttError('ERR_MQTT_PROTOCOL', 'Invalid MQTT subscription acknowledgment');
    return first;
  }

  changeSubscriptions(
    topics: readonly string[],
    command: 'subscribe',
    options?: Readonly<SubscribeOptions<Bytes>>,
  ): Promise<SubscribeResult[]>;
  changeSubscriptions(topics: readonly string[], command: 'unsubscribe'): Promise<UnsubscribeResult[]>;
  async changeSubscriptions(
    topics: readonly string[],
    command: 'subscribe' | 'unsubscribe',
    options?: Readonly<SubscribeOptions<Bytes>>,
  ): Promise<SubscribeResult[] | UnsubscribeResult[]> {
    const { onMessage, noLocal, retainAsPublished, retainHandling } = options ?? {};
    // A JavaScript caller can pass any value. Only a missing QoS means 0.
    const { qos = 0 }: Readonly<{ qos?: number }> = options ?? {};
    if (this.closing) throw closingError();
    if (this.failure) throw this.failure;
    const given: unknown = topics;
    if (!Array.isArray(given) || given.length === 0)
      throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT topic filter list must be a non-empty array');
    const filters: string[] = [];
    for (const topic of topics) {
      if (!validateTopic(topic)) throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Invalid MQTT topic filter');
      if (this.transport.supportsSharedSubscriptions === false && topic.startsWith('$share/'))
        throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Unsupported shared subscription');
      filters.push(topic);
    }
    if (qos !== 0 && qos !== 1 && qos !== 2) throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Unsupported MQTT subscription QoS');
    if (qos > 0 && this.onMessage === undefined && onMessage === undefined)
      throw new MqttError(
        'ERR_MQTT_INVALID_ARGUMENT',
        `QoS ${String(qos)} subscription requires onMessage in its options or in the client options`,
      );
    const subscribing = command === 'subscribe';
    for (const topic of filters) {
      const problem = subscriptionFlagsProblem(topic, { noLocal, retainAsPublished, retainHandling });
      if (problem !== undefined) throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', problem);
      // The broker would answer with a DISCONNECT or a refusal (MQTT 5 sections 3.2.2.3.11 and 3.2.2.3.13).
      if (subscribing && !this.sharedSubscriptions && topic.startsWith('$share/'))
        throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Broker does not support shared subscriptions');
      if (subscribing && !this.wildcardSubscriptions && /[+#]/.test(topic))
        throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Broker does not support wildcard subscriptions');
    }
    const target = onMessage === undefined ? undefined : this.target(onMessage);
    if (!subscribing) {
      const changes = filters.map((filter) => this.routes.unsubscribe(filter));
      return this.executeSubscriptions(filters, 'unsubscribe', 0, undefined, false, changes);
    }
    const changes = this.routes.subscribeMany(filters, target, this.subscriptionIdentifiers);
    if (changes !== undefined) return this.executeSubscriptions(filters, 'subscribe', qos, options, target !== undefined, changes);
    const results: SubscribeResult[] = [];
    const outcomes: BatchSubscribeOutcome[] = [];
    let firstRefusal: MqttError | undefined;
    for (const filter of filters) {
      const change = this.routes.subscribe(filter, target, this.subscriptionIdentifiers);
      try {
        const [result] = await this.executeSubscriptions([filter], 'subscribe', qos, options, target !== undefined, [change]);
        if (result !== undefined) {
          results.push(result);
          outcomes.push({ result });
        }
      } catch (error) {
        if (!(error instanceof MqttError) || error.fatal || error.code !== 'ERR_MQTT_REFUSED') throw error;
        firstRefusal ??= error;
        outcomes.push({ error });
      }
    }
    if (firstRefusal !== undefined) {
      batchSubscribeOutcomes.set(firstRefusal, outcomes);
      throw firstRefusal;
    }
    return results;
  }

  private executeSubscriptions(
    filters: readonly string[],
    command: 'subscribe',
    qos: 0 | 1 | 2,
    options: Readonly<SubscribeOptions<Bytes>> | undefined,
    handled: boolean,
    changes: readonly (Readonly<RouteChange> | undefined)[],
  ): Promise<SubscribeResult[]>;
  private executeSubscriptions(
    filters: readonly string[],
    command: 'unsubscribe',
    qos: 0,
    options: undefined,
    handled: false,
    changes: readonly (Readonly<RouteChange> | undefined)[],
  ): Promise<UnsubscribeResult[]>;
  private async executeSubscriptions(
    filters: readonly string[],
    command: 'subscribe' | 'unsubscribe',
    qos: 0 | 1 | 2,
    options: Readonly<SubscribeOptions<Bytes>> | undefined,
    handled: boolean,
    changes: readonly (Readonly<RouteChange> | undefined)[],
  ): Promise<SubscribeResult[] | UnsubscribeResult[]> {
    const subscribing = command === 'subscribe';
    let reservation: ReturnType<SubscriptionExchanges['reserveMany']>;
    try {
      reservation = this.subscriptions.reserveMany(
        filters,
        subscribing ? 'suback' : 'unsuback',
        qos,
        changes,
        subscribing
          ? (reasonCodes) => {
              this.subscriptionQos?.answered(qos, handled);
              if (reasonCodes === undefined) return;
              for (const code of reasonCodes)
                if (code === 0 || code === 1 || code === 2) this.subscriptionQos?.granted(code, handled);
            }
          : undefined,
      );
    } catch (error) {
      for (const change of changes) change?.settle(false);
      throw error;
    }
    if (subscribing) this.subscriptionQos?.requested(qos, handled);
    const { messageId } = reservation;
    const packet: ClientPacket = subscribing
      ? { cmd: 'subscribe', messageId, topics: filters, qos }
      : { cmd: 'unsubscribe', messageId, topics: filters };
    if (packet.cmd === 'subscribe') {
      const subId = changes.find((change) => change !== undefined && change.identifier !== 0)?.identifier;
      if (subId !== undefined) packet.subscriptionIdentifier = subId;
      if (options?.noLocal === true) packet.noLocal = true;
      if (options?.retainAsPublished === true) packet.retainAsPublished = true;
      if (options?.retainHandling !== undefined) packet.retainHandling = options.retainHandling;
    }
    return this.operations.run(async () => {
      try {
        const sent = this.sendIdentified(packet, subscribing ? 'MQTT subscription send failed' : 'MQTT unsubscribe send failed');
        const [{ reasonCodes, reasonString, userProperties }] = await Promise.all([reservation.acknowledged, sent]);
        const details = reasonString === undefined ? {} : { reasonString };
        const props = userProperties === undefined ? {} : { userProperties };
        const subscribed: SubscribeResult[] = [];
        const unsubscribed: UnsubscribeResult[] = [];
        const outcomes: BatchSubscribeOutcome[] = [];
        let firstRefusal: MqttError | undefined;
        for (const reasonCode of reasonCodes) {
          if (subscribing && (reasonCode === 0 || reasonCode === 1 || reasonCode === 2) && reasonCode <= qos) {
            const result: SubscribeResult = { grantedQos: reasonCode, reasonCode, ...details, ...props };
            subscribed.push(result);
            outcomes.push({ result });
          } else if (!subscribing && (reasonCode === 0 || reasonCode === 17)) {
            unsubscribed.push({ reasonCode, ...details });
          } else {
            const error = new MqttError('ERR_MQTT_REFUSED', 'MQTT acknowledgment refused', {
              fatal: false,
              reasonCode,
              reasonString,
              userProperties,
            });
            firstRefusal ??= error;
            if (subscribing) outcomes.push({ error });
          }
        }
        if (firstRefusal !== undefined) {
          if (subscribing && filters.length > 1) batchSubscribeOutcomes.set(firstRefusal, outcomes);
          throw firstRefusal;
        }
        return subscribing ? subscribed : unsubscribed;
      } finally {
        reservation.release();
      }
    });
  }

  private target(onMessage: MessageHandler<Bytes>): RouteTarget {
    const { toBytes } = this.options;
    if (!hasHandler(onMessage) || toBytes === undefined)
      throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Unsupported MQTT subscription handler');
    return routeTarget(onMessage, toBytes);
  }

  private matchRoutes(packet: Readonly<Pick<PublishMessage, 'topic' | 'subscriptionIdentifiers'>>): readonly Route[] | undefined {
    return this.routes.empty ? undefined : this.routes.match(packet, this.subscriptionIdentifiers, this.onMessage !== undefined);
  }

  /** The routes that `packet` got when it arrived. Undefined leaves it to the handler in the options. */
  private takeRoutes(packet: object): readonly Route[] | undefined {
    const routes = this.inboundRoutes.get(packet);
    this.inboundRoutes.delete(packet);
    return routes;
  }

  /** Take a QoS 1 or QoS 2 PUBLISH within the Receive Maximum. The name is from its first use. */
  private receiveQosOne(packet: AcknowledgedMessage<Bytes>): void {
    if (this.inboundExchanges.size > 0) {
      // A session cannot change within a connection, so a QoS 2 PUBLISH with the identifier of an open exchange of this
      // connection is a duplicate until PUBREL, with or without DUP. MQTT-4.3.3-10: it starts no second delivery. It gets
      // PUBREC again once the client submitted the first one, and until then the PUBREC that follows the handler answers
      // it.
      const received = this.inboundExchanges.get(packet.messageId);
      if (received !== undefined) {
        // MQTT-2.2.1-4: the broker may not use the identifier for another message before it has the PUBCOMP.
        if (received === 'released' || packet.qos === 1)
          this.rejectProtocolInput(new ProtocolInputError('MQTT PUBLISH reused a Packet Identifier before PUBCOMP', 0x82));
        else if (received === 'acknowledged') {
          if (this.delivery) this.delivery.repeat(packet.messageId);
          else void this.answer({ cmd: 'pubrec', messageId: packet.messageId, reasonCode: 0 });
        }
        return;
      }
    }
    if (this.inboundOutstanding >= this.receiveMaximum) {
      void this.abort(new MqttError('ERR_MQTT_PROTOCOL', 'MQTT Receive Maximum exceeded', { reasonCode: 0x93 }), 0x93).catch(
        () => {},
      );
      return;
    }
    this.inboundOutstanding += 1;
    if (packet.qos === 2) this.inboundExchanges.set(packet.messageId, 'received');
    // Chosen now. The message goes to the subscriptions of this moment, also when one ends or gets another handler while
    // the message waits.
    const routes = this.matchRoutes(packet);
    if (routes !== undefined) this.inboundRoutes.set(packet, routes);
    if (this.delivery) this.delivery.schedule(packet);
    else {
      this.inboundQueue.push(packet);
      if (this.activation === 'active') this.startInbound();
    }
  }

  deliver(packet: AcknowledgedMessage<Bytes>, ready?: Ready): void {
    if (!ready) this.inboundUnsettled += 1;
    if (packet.qos === 1) this.deliverQosOne(packet, ready);
    else void this.deliverQosTwo(packet, ready);
  }

  /** Call the handler. One that returns no promise costs no promise either, and its message is done in this call. */
  private deliverQosOne(packet: QosOneMessage<PublishMessage<Bytes>>, ready?: Ready): void {
    const { messageId } = packet;
    const routes = this.inboundRoutes.size === 0 ? undefined : this.takeRoutes(packet);
    const handler = this.onMessage;
    const entry = routes === undefined && handler === undefined ? -messageId : messageId;
    try {
      const handled = routes === undefined ? handler?.(packet) : deliverTo(routes, packet);
      if (handled !== undefined) {
        void this.settleQosOne(handled, entry, ready);
        return;
      }
    } catch (reason) {
      this.failHandler(reason);
      this.finishQosOne(undefined, ready);
      return;
    }
    this.finishQosOne(entry, ready);
  }

  private async settleQosOne(handled: Readonly<PromiseLike<void>>, entry: number, ready: Ready | undefined): Promise<void> {
    let answer: number | undefined;
    try {
      // A session that the handler itself ended runs nothing more under the limit, and nobody would observe a rejection.
      await (this.handlers === undefined || this.failure !== undefined
        ? handled
        : this.handlers.run(async () => handled, 'inbound-publish'));
      answer = entry;
    } catch (reason) {
      this.failHandler(reason);
    }
    this.finishQosOne(answer, ready);
    if (ready === undefined) this.startInbound();
  }

  /** Acknowledge a message after its handler. Without `entry` the handler failed. */
  private finishQosOne(entry: number | undefined, ready: Ready | undefined): void {
    if (ready !== undefined) {
      if (entry !== undefined || this.closing) ready(entry);
      return;
    }
    if (entry !== undefined) {
      this.acknowledgments.add(entry);
      // `resume` continues with the next message.
      if (this.acknowledgments.pause()) return;
    }
    this.inboundUnsettled -= 1;
  }

  /** Hand the acknowledgments to the transport in one write. A transport can throw, and the last write must not. */
  // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async method allocates a second promise and a suspended call for every read that brings a QoS 1 message. docs/measurements.md#one-read-buffer-and-one-promise-for-each-write records the cost.
  private submitAcknowledgments(entries: readonly number[]): Promise<void> {
    const { acknowledgments } = this.transport;
    // They leave the Receive Maximum before the write, because the broker can send the next message in answer to it.
    this.inboundOutstanding -= entries.length;
    return acknowledgments === undefined || this.onDiagnostic !== undefined
      ? this.submitObserved(entries)
      : acknowledgments.write(entries);
  }

  /** The same for a transport that takes one PUBACK at a time and for a client with an observer. */
  private async submitObserved(entries: readonly number[]): Promise<void> {
    const { onDiagnostic: observer } = this;
    const { acknowledgments } = this.transport;
    let sent: Promise<void>;
    if (acknowledgments === undefined) {
      const [entry = 0] = entries;
      sent = this.sendPacket({ cmd: 'puback', messageId: Math.abs(entry), reasonCode: entry > 0 ? 0 : unhandledReason });
    } else {
      sent = acknowledgments.write(entries);
      if (observer !== undefined) for (let left = entries.length; left > 0; left--) reportPacket(observer, 'outbound', 'puback');
    }
    await sent;
    for (const entry of entries) if (entry < 0) this.reportUnhandled({ kind: 'refused', qos: 1 });
  }

  /**
   * Deliver a QoS 2 publication once, then send PUBREC. The delivery is recorded before the handler runs, so a duplicate
   * PUBLISH never starts a second one. A handler that fails removes its own delivery again, so the next PUBLISH with that
   * Packet Identifier is delivered. An earlier connection may have called the handler already. When it fulfilled, only
   * PUBREC follows. When it still runs, the PUBLISH waits for it, as a duplicate on that connection would. PUBREC follows
   * when the handler fulfills, and this connection calls the handler only when that one failed.
   */
  private async deliverQosTwo(packet: QosTwoMessage<PublishMessage<Bytes>>, ready?: Ready): Promise<void> {
    const { messageId } = packet;
    const inbound = (this.inbound ??= inboundQosTwo());
    // A sender sets DUP on every PUBLISH it sends again (MQTT-3.3.1-1) and gives a new PUBLISH an identifier that no open
    // exchange has (MQTT-2.2.1-4). A PUBLISH without DUP whose identifier an earlier connection recorded therefore
    // belongs to a broker session that replaced the recorded one, for example behind a CONNACK that this client never
    // read. It is a new message, and its delivery replaces the record.
    const earlier = packet.dup ? inbound.phase(messageId) : undefined;
    // Declared outside the try block. A closure that captured a variable of the block would make each delivery allocate a
    // context for it.
    let handling = false;
    let deliver = earlier !== 'delivered';
    try {
      if (earlier === 'handling') {
        // The handler timeout covers the wait, as it covers a handler of this connection.
        const outcome = async (): Promise<boolean> => inbound.outcome(messageId);
        deliver = !(await (this.handlers === undefined ? outcome() : this.handlers.run(outcome, 'inbound-publish')));
        if (this.writesEnded) return;
      }
      if (deliver) {
        if (this.closing) {
          this.inboundRoutes.delete(packet);
          ready?.();
          return;
        }
        handling = true;
        const handled = this.handleQosTwo(packet, inbound);
        await (this.handlers === undefined || this.failure !== undefined
          ? handled
          : this.handlers.run(async () => handled, 'inbound-publish'));
        handling = false;
      } else {
        this.inboundRoutes.delete(packet);
        // `answer` says why a write does not start while the client handles the packet that causes it.
        await Promise.resolve();
      }
      const written = ready ? undefined : this.acknowledgments.written();
      // The delivery becomes durable without that wait, because a restarted process would call the handler again.
      if (written !== undefined) await Promise.all([written, this.commitStep('inbound-publish')]);
      if (this.writesEnded) return;
      const write = async (): Promise<void> => {
        if (this.session?.commit === undefined) this.advanceExchange('pubrec', messageId);
        await this.sendPacket({ cmd: 'pubrec', messageId, reasonCode: 0 });
        this.wrote = true;
      };
      if (ready) ready(write, this.session?.commit !== undefined);
      else await this.operations.run(write, 'inbound-publish');
    } catch (reason) {
      if (handling) this.failHandler(reason);
      else this.failInbound(reason);
      if (this.closing) ready?.();
    } finally {
      if (!ready) this.advanceInbound();
    }
  }

  /** Call the handler for a QoS 2 message and record the outcome, also after the connection ended. */
  private async handleQosTwo(packet: QosTwoMessage<PublishMessage<Bytes>>, inbound: InboundQosTwo): Promise<void> {
    const { messageId } = packet;
    const routes = this.inboundRoutes.size === 0 ? undefined : this.takeRoutes(packet);
    const handler = this.onMessage;
    // A delivered record of an earlier connection is about another message by now. It must not outlive this one when
    // its handler fails, and `release` is the step that a store makes durable.
    inbound.release(messageId);
    const delivery = inbound.begin(messageId);
    try {
      await (routes === undefined ? handler?.(packet) : deliverTo(routes, packet));
    } catch (reason) {
      inbound.failed(messageId, delivery);
      throw reason;
    }
    // The handler can settle after its connection ended, so its outcome reaches the record through the token of this
    // delivery, whatever became of the session.
    inbound.delivered(messageId, delivery);
    // The client accepts a message that no handler takes. A refusing PUBREC would make Mosquitto stop the delivery
    // on this connection, and the broker does not send a refused message again either (MQTT-4.4.0-2).
    if (routes === undefined && handler === undefined) this.reportUnhandled({ kind: 'dropped', qos: 2 });
  }

  private reportUnhandled(event: ClientDiagnostic): void {
    if (this.onDiagnostic !== undefined) void notifyObserver(this.onDiagnostic, event);
  }

  private failHandler(reason: unknown): void {
    this.failInbound(reason, 'handler');
  }

  /** An earlier failure already owns the session, even when a handler rethrows it. */
  failInbound(reason: unknown, origin?: 'handler'): void {
    if (!this.failure && !this.closing)
      void this.abort(
        reason instanceof Error ? endingFailure(reason) : new Error('MQTT inbound delivery failed', { cause: reason }),
        undefined,
        origin,
      ).catch(() => {});
  }

  /**
   * The client writes a PUBREC or PUBCOMP next, after any commit that it had to wait for. From then on the broker may
   * send the PUBREL, or another publication. The state changes before the write, because the broker can answer before the
   * write settles.
   */
  private advanceExchange(cmd: 'pubrec' | 'pubcomp', messageId: number): void {
    const exchange = this.inboundExchanges.get(messageId);
    if (cmd === 'pubrec') {
      if (exchange === 'received') this.inboundExchanges.set(messageId, 'acknowledged');
    } else if (exchange === 'released') {
      this.inboundExchanges.delete(messageId);
      this.inboundOutstanding -= 1;
    }
  }

  /** A delivery or a PUBCOMP write settled. The next publication starts once none is left. */
  private advanceInbound(): void {
    this.inboundUnsettled -= 1;
    this.startInbound();
  }

  private startInbound(): void {
    // `disconnect` and `fail` empty the queue.
    while (this.inboundUnsettled === 0) {
      const next = this.inboundQueue.shift();
      if (next === undefined) return;
      this.deliver(next);
    }
  }

  /** PUBREC and PUBCOMP continue an outbound QoS 2 exchange. PUBREL ends an inbound one. */
  private receiveQosTwoControl(packet: Readonly<QosTwoControl>): void {
    const { cmd, messageId, reasonCode: code } = packet;
    if (cmd === 'pubrel') {
      this.receiveRelease(messageId);
      return;
    }
    if (cmd === 'pubcomp') {
      const matched = this.outbound?.completed(messageId, code);
      if (matched !== undefined) this.session?.completed(messageId, code, matched === 'resent');
      else if (this.activation === 'opening') this.rejectBeforeConnack(cmd);
      return;
    }
    const matched = this.outbound?.received(messageId, code, packet);
    if (matched === undefined) {
      // MQTT-4.3.3-4 asks for a PUBREL after each accepting PUBREC. For a Packet Identifier without an exchange it
      // carries Packet Identifier not found, so the broker can drop what it holds.
      if (code < 128 && this.activation === 'active' && !this.writesEnded)
        this.answerUnknown({ cmd: 'pubrel', messageId, reasonCode: this.unknownIdentifierReason() });
      else if (this.activation === 'opening') this.rejectBeforeConnack(cmd);
    } else if (matched !== 'ignored') this.session?.received(messageId, code, matched === 'resent');
  }

  /** MQTT-4.3.3-11: every PUBREL gets a PUBCOMP. It frees the Packet Identifier and its place in the Receive Maximum. */
  private receiveRelease(messageId: number): void {
    if (this.writesEnded) return;
    if (this.activation === 'opening') {
      this.rejectBeforeConnack('pubrel');
      return;
    }
    const received = this.inboundExchanges.get(messageId);
    // The client has sent no PUBREC, so `release` must not end the record that an earlier connection may have left.
    const released = received === 'received' ? 'handling' : this.inbound?.release(messageId);
    if (released === undefined) {
      this.answerUnknown({ cmd: 'pubcomp', messageId, reasonCode: this.unknownIdentifierReason() });
      return;
    }
    // The handler has not finished, on this connection or since an earlier one, so the client has sent no PUBREC. A PUBCOMP
    // would end the exchange of a publication whose handler can still fail.
    if (released === 'handling') {
      this.rejectProtocolInput(new ProtocolInputError('MQTT PUBREL arrived before PUBREC', 0x82));
      return;
    }
    if (received === undefined) {
      void this.answer({ cmd: 'pubcomp', messageId, reasonCode: 0 });
      return;
    }
    this.delivery?.release(messageId);
    this.inboundExchanges.set(messageId, 'released');
    this.inboundUnsettled += 1;
    void this.answer({ cmd: 'pubcomp', messageId, reasonCode: 0 }, true);
  }

  /**
   * Reason code 0x92, Packet Identifier not found, takes a fifth byte. A broker whose Maximum Packet Size is 4 gets the
   * four-byte form without a reason code, because MQTT-3.2.2-15 forbids a larger packet.
   */
  private unknownIdentifierReason(): 0 | 0x92 {
    return this.publications.packetLimit < 5 ? 0 : 0x92;
  }

  private answerUnknown(packet: Readonly<Extract<ClientPacket, { cmd: 'pubrel' | 'pubcomp' }>>): void {
    // An unknown identifier changes no stored state. Only an earlier PUBREL can hold its reply back.
    if (this.releaseTurn === undefined) {
      void this.answer(packet);
      return;
    }
    void this.afterReleaseCommit(false, () => {
      if (!this.writesEnded) void this.answer(packet);
    }).catch(this.failInbound.bind(this));
  }

  /**
   * Answer a packet that just arrived with a PUBREC, PUBREL or PUBCOMP. The write starts on the next microtask, because
   * a transport may deliver a packet from inside its own write call and the packet input does not take bytes while it
   * handles one. A failed write ends the session.
   * `endsExchange` marks the PUBCOMP of a publication of this connection, so the next waiting PUBLISH starts once the
   * write settled.
   */
  async answer(
    packet: Readonly<Extract<ClientPacket, { cmd: 'pubrec' | 'pubrel' | 'pubcomp' }>>,
    endsExchange = false,
  ): Promise<void> {
    try {
      await this.operations.run(async () => {
        await Promise.resolve();
        if (this.writesEnded) return;
        if (endsExchange && this.session?.commit === undefined) this.advanceExchange('pubcomp', packet.messageId);
        await this.sendPacket(packet);
        this.wrote = true;
      }, 'inbound-publish');
    } catch (reason) {
      this.failInbound(reason);
    } finally {
      if (endsExchange) this.advanceInbound();
    }
  }

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The transport receives the caller's writable payload without copying it (packetTransport in test/types/mutable-contracts.ts). A read-only type would be false.
  publish(topic: string, payload: string | Uint8Array, options?: ReadonlyDeep<PublishOptions & { qos?: 0 }>): Promise<void>;
  publish(
    topic: string,
    // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The transport receives the caller's writable payload without copying it (packetTransport in test/types/mutable-contracts.ts). A read-only type would be false.
    payload: string | Uint8Array,
    options: ReadonlyDeep<PublishOptions & { qos: 1 | 2 }>,
  ): Promise<PublishResult>;
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The transport receives the caller's writable payload without copying it (packetTransport in test/types/mutable-contracts.ts). A read-only type would be false.
  publish(topic: string, payload: string | Uint8Array, options?: ReadonlyDeep<PublishOptions>): Promise<void | PublishResult>;
  // oxlint-disable-next-line typescript/promise-function-async, typescript/prefer-readonly-parameter-types -- Removing it would cost performance. An async method allocates a second promise and a suspended call for every publish (docs/measurements.md#fewer-objects-per-publish). The client hands `payload` to `PacketTransport.send` inside a `ClientPacket` without a copy, and a custom transport receives that packet with a writable payload (`packetTransport` in test/types/mutable-contracts.ts). A read-only parameter type would be false.
  publish(topic: string, payload: string | Uint8Array, options?: ReadonlyDeep<PublishOptions>): Promise<void | PublishResult> {
    try {
      if (this.closing) throw closingError();
      if (this.failure) throw this.failure;
      const topicBytes = topicNameBytes(topic);
      if (topicBytes === undefined) throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Invalid MQTT topic name');
      const qos: unknown = options?.qos ?? 0;
      if (qos !== 0 && qos !== 1 && qos !== 2) throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Unsupported MQTT publish QoS');
      const wait: unknown = options?.wait;
      if (wait !== undefined && typeof wait !== 'boolean')
        throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT publish wait must be a boolean');
      const signal: unknown = options?.signal;
      if (signal !== undefined && !isAbortSignal(signal))
        throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT publish signal must be an AbortSignal');
      signal?.throwIfAborted();
      if (qos > this.maximumQos) throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Broker does not support QoS ' + String(qos));
      const publication = capturePublication(
        topic,
        payload,
        // A JavaScript caller can pass null. It means no options here, as it does for subscribe and disconnect.
        options ?? undefined,
        this.retainAvailable,
        this.publications.byteLimit,
        this.publications.packetLimit,
        qos,
        topicBytes,
      );
      if (wait === true) publication.wait = true;
      const admission = this.publications.reserve(
        topicBytes,
        publication.payloadBytes,
        publication.propertyBytes,
        qos,
        wait,
        signal,
      );
      return typeof admission === 'function'
        ? this.startPublish(publication, admission, qos, signal)
        : this.publishAfter(admission, async (release) => this.startPublish(publication, release, qos, signal));
    } catch (reason) {
      return rejected(reason);
    }
  }

  /** Start a publication once the publications before it leave a place. */
  private async publishAfter(
    waiting: Readonly<{ ready: Readonly<Promise<void>>; claim: () => ReturnType<PublicationAdmission['reserve']> }>,
    start: (release: () => void) => Promise<void | PublishResult>,
  ): Promise<void | PublishResult> {
    let admission: ReturnType<PublicationAdmission['reserve']> | typeof waiting = waiting;
    while (typeof admission !== 'function') {
      await admission.ready;
      admission = admission.claim();
    }
    return start(admission);
  }

  // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async method allocates a second promise and a suspended call for every publish. docs/measurements.md#fewer-objects-per-publish records the cost.
  private startPublish(
    publication: OutgoingPublication,
    release: () => void,
    qos: 0 | 1 | 2,
    signal: Readonly<AbortSignal> | undefined,
  ): Promise<void | PublishResult> {
    if (qos !== 0 && this.outbound) return this.outbound.enqueue(publication, release, signal);
    // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async arrow allocates a second promise for every QoS 0 publish. test/bench/promise-forwarding.ts measures about 97 bytes and 41 to 57 ns more for each awaited call (docs/measurements.md).
    const write = () => this.sendPacket(publishPacket(publication), publication.wait, publication.topicBytes);
    return this.resendPhase === undefined ? this.qosZeroWrites.run(write, release) : this.afterResends(write, release);
  }

  /** The queue observes both the write and the PUBACK. A durable exchange has an additional commit to wait for. */
  private writePublication(publication: OutgoingPublication, messageId: number) {
    const end = this.operations.publicationDeadline();
    try {
      const sent = this.sendIdentified(
        publishPacket(publication, messageId),
        'MQTT publication send failed',
        publication.wait,
        publication.topicBytes,
      );
      return { sent, end };
    } catch (reason) {
      end();
      throw reason;
    }
  }

  /** Write each QoS 1 or QoS 2 PUBLISH with the DUP flag `dup` and wait for its PUBACK or PUBREC. */
  private transmitter(dup: boolean) {
    // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async function allocates a second promise and a suspended call for every QoS 1 and QoS 2 publish. docs/measurements.md#fewer-objects-per-publish records the cost.
    return (publication: OutgoingPublication, messageId: number, acknowledgment: Readonly<Promise<number>>): Promise<number> => {
      const answered = () => acknowledgment;
      // A session that ends rejects the caller and `acknowledgment` first. This promise then still waits for the native
      // write, which releases its bytes later.
      // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async function allocates a second promise and a suspended call for every QoS 1 and QoS 2 publish. docs/measurements.md#fewer-objects-per-publish records the cost.
      return this.operations.time(() => {
        const sent = dup
          ? this.resend(publishPacket(publication, messageId, true))
          : this.sendIdentified(
              publishPacket(publication, messageId),
              'MQTT publication send failed',
              publication.wait,
              publication.topicBytes,
            );
        return sent.then(answered);
      }, 'outbound-publish');
    };
  }

  /**
   * The transmit function for a session state that makes its changes durable. The record of a publication is durable
   * before its first PUBLISH leaves, so a restarted process knows every Packet Identifier that the broker may hold. A
   * refusal by the broker and a withdrawal by the write budget are durable before the caller learns of them. The caller
   * may then publish the message again, and a restarted process must not send the stored copy as well (MQTT-4.4.0-2).
   */
  private transmitDurable(transmit: Transmit): Transmit {
    // The last wait that has not ended. A store may fulfill one wait and make the next record durable in the same turn,
    // and its commit then returns undefined. Each wait therefore follows the one before, so the PUBLISH packets keep the
    // order of their records, which is the order a resumed session sends them again in (MQTT-4.6.0-1).
    let turn: Promise<void> | undefined;
    return async (publication, messageId, acknowledgment) => {
      // The session can end during the first wait. The queue then rejects this promise, and `transmit` never observes it.
      acknowledgment.catch(ignore);
      // An abort settles the publish during the wait, and the caller may then reuse the payload and Correlation Data.
      const stored = this.session?.recorded(messageId) ?? publication;
      const wait = this.commitAfter(turn, 'outbound-publish');
      if (wait !== undefined) {
        const ended = wait.catch(ignore);
        turn = ended;
        try {
          await wait;
        } finally {
          if (turn === ended) turn = undefined;
        }
      }
      // MQTT-3.14.4-1: nothing follows a DISCONNECT that became due during the wait. The record stays for a resume.
      if (this.writesEnded) throw this.writesEnded;
      let code: number | undefined;
      try {
        code = await transmit(stored, messageId, acknowledgment);
        return code;
      } finally {
        // A refusal by the broker removed the publication from the session state. So did a write budget error, which
        // rejects `transmit` and leaves the session open. A session that ended commits nothing more.
        if ((code === undefined || code >= 128) && this.failure === undefined) await this.commitStep('outbound-publish');
      }
    };
  }

  /**
   * The release function for a session state that makes its changes durable. The record that the PUBREC arrived is
   * durable before the PUBREL leaves. Otherwise a restarted process would send the PUBLISH again after the broker
   * released the message, which delivers it twice. The queue calls this function while the PUBREC is handled, and the
   * packet listener stores the PUBREC after that call, so the commit starts one microtask later. A resent PUBREL
   * continues an exchange whose PUBREC `open` made durable.
   */
  private releaseDurable(release: Release): Release {
    return async (messageId, completion, resent) => {
      if (resent) return release(messageId, completion, resent);
      // The session can end during the wait. The queue then rejects this promise, and `release` never observes it.
      completion.catch(ignore);
      return this.afterReleaseCommit(true, async () => release(messageId, completion, resent));
    };
  }

  /** Launch replies in arrival order, without waiting for their writes or exchanges to settle. */
  private async afterReleaseCommit<Result>(commit: boolean, write: () => Result): Promise<Awaited<Result>> {
    const earlier = this.releaseTurn;
    const ready = Promise.resolve().then(async () => {
      await (commit ? this.commitAfter(earlier, 'outbound-publish') : earlier);
      return { result: write() };
    });
    const turn = ready.then(ignore, ignore);
    this.releaseTurn = turn;
    const { result } = await ready.finally(() => {
      if (this.releaseTurn === turn) this.releaseTurn = undefined;
    });
    return await result;
  }

  /**
   * The packet writer for a session state that makes its changes durable. A PUBREC leaves once the delivery it confirms
   * is durable, also when a handler of an earlier connection made it. Otherwise a restarted process has no record of the
   * delivery, and the window in which the handler runs twice lasts until the PUBREC reaches the broker. A PUBCOMP leaves
   * once the end of its exchange is durable. Otherwise a restarted process keeps a Packet Identifier that the broker has
   * freed, and a new message that reuses it gets PUBREC without a delivery. Both callers change the session state before
   * they write, in the same turn. PUBREC and PUBCOMP share one chain, so each wait follows the wait of the PUBREC or
   * PUBCOMP before it, as the waits before PUBLISH and PUBREL each follow the one before. A new message waits
   * until the PUBCOMP before it is written, but a PUBLISH that the broker sends again on this connection after its PUBREC
   * gets another PUBREC at once. A store may fulfill the wait of that PUBREC inside the commit
   * of the next delivery and return undefined, and the PUBRECs would then leave out of order (MQTT-4.6.0-3).
   */
  private sendDurably(send: PacketTransport<Bytes>['send']): PacketTransport<Bytes>['send'] {
    // A restarted client needs a handler as soon as the broker can deliver at the requested QoS, even before SUBACK.
    // Later subscription changes and publishes must not pass that SUBSCRIBE. Inbound replies have their own order.
    const turns: Record<'delivery' | 'subscription', Promise<void> | undefined> = {
      delivery: undefined,
      subscription: undefined,
    };
    this.durableTurns = turns;
    return async (packet, waitForDrain) => {
      const delivery = packet.cmd === 'pubrec' || packet.cmd === 'pubcomp';
      if (delivery || packet.cmd === 'subscribe' || packet.cmd === 'unsubscribe' || packet.cmd === 'publish') {
        const order = delivery ? 'delivery' : 'subscription';
        const earlier = turns[order];
        // QoS 0 cannot raise the highest QoS the broker may deliver. The callers have deadlines of their own.
        const commit = delivery || (packet.cmd === 'subscribe' && (packet.qos ?? 0) > 0);
        const wait = commit ? this.commitAfter(earlier, undefined) : earlier;
        if (wait !== undefined) {
          const ended = wait.catch(ignore);
          turns[order] = ended;
          try {
            await wait;
          } finally {
            if (turns[order] === ended) turns[order] = undefined;
          }
        }
        // MQTT-3.14.4-1: nothing follows a DISCONNECT that became due during the wait. A session that ended before the
        // call has no wait, and its change may not be durable either.
        if (this.writesEnded) throw this.writesEnded;
        if (delivery) this.advanceExchange(packet.cmd, packet.messageId);
      }
      await send(packet, waitForDrain);
    };
  }

  /**
   * Commit the changes made so far and return the wait for that commit, which also waits for `earlier`, the wait of the
   * packet before. The commit starts in the caller's turn, so a change of that turn joins the batch that waits. Returns
   * undefined when nothing waits, and when the session ended, because a session that ended commits nothing more. With
   * `deadlineOwner` the wait runs under the operation deadline.
   */
  private commitAfter(
    earlier: Readonly<Promise<void>> | undefined,
    deadlineOwner: DeadlineOwner | undefined,
  ): Promise<void> | undefined {
    if (this.failure !== undefined) return undefined;
    const committed = this.session?.commit?.();
    if (committed === undefined && earlier === undefined) return undefined;
    const durable = committed === undefined ? undefined : this.durable(committed);
    // The wait can end first, at its deadline or with the session, and nothing else observes this promise then.
    durable?.catch(ignore);
    const wait = async (): Promise<void> => {
      if (earlier !== undefined) await earlier;
      if (durable !== undefined) await durable;
    };
    return deadlineOwner === undefined ? wait() : this.operations.run(wait, deadlineOwner);
  }

  /** Wait under the operation deadline until the session state has made its changes durable. */
  async commitStep(deadlineOwner: DeadlineOwner): Promise<void> {
    const committed = this.session?.commit?.();
    if (committed === undefined) return;
    const durable = this.durable(committed);
    // The operation below can end first, at its deadline or with the session, and nothing else observes this promise then.
    durable.catch(ignore);
    await this.operations.run(async () => durable, deadlineOwner);
  }

  /**
   * Wait for a commit of the session state. A store that fails can no longer keep what the session promised, so the
   * session ends with the error of the store. The DISCONNECT with reason 0 leaves the broker's session to the connection
   * that follows. A session that already ended has written its last packet and closed its transport, so a later failure
   * changes nothing. Once a DISCONNECT is due, the session closes the transport without a second DISCONNECT
   * (MQTT-3.14.4-1).
   */
  private async durable(committed: Readonly<Promise<void>>): Promise<void> {
    try {
      await committed;
    } catch (reason) {
      const failure = storeFailure(reason);
      if (this.failure === undefined) void this.abort(failure, this.writesEnded === undefined ? 0 : undefined).catch(ignore);
      // The session failed in the call above, unless it had failed before.
      throw this.failure ?? failure;
    }
  }

  /**
   * Write the PUBREL of an outbound QoS 2 exchange and wait for its PUBCOMP. Both reason codes of a PUBCOMP end the
   * exchange. 0x92 says the broker no longer knows the Packet Identifier, which happens when it already released the
   * message and its first PUBCOMP was lost with an earlier connection.
   */
  private async releasePublication(messageId: number, completion: Readonly<Promise<number>>, resent: boolean): Promise<number> {
    // The end of the session rejects `completion`.
    return this.operations.time(async () => {
      await (resent ? this.resend({ cmd: 'pubrel', messageId, reasonCode: 0 }) : this.answerPubrec(messageId));
      return completion;
    }, 'outbound-publish');
  }

  /**
   * Write the PUBREL for a PUBREC that just arrived. A transport may deliver the PUBREC from inside its own write call,
   * and the packet input does not take bytes while it handles a packet, so the PUBREL leaves on the next microtask. The
   * PUBRELs still leave in the order the PUBRECs arrived (MQTT-4.6.0-4).
   */
  private async answerPubrec(messageId: number): Promise<void> {
    await Promise.resolve();
    // MQTT-3.14.4-1: a PUBREC that arrives once DISCONNECT is due gets no PUBREL. The exchange stays for a resume.
    if (this.writesEnded) throw this.writesEnded;
    // Only a PUBCOMP that arrives from here on answers this PUBREL.
    this.outbound?.released(messageId);
    await this.sendIdentified({ cmd: 'pubrel', messageId, reasonCode: 0 }, 'MQTT publication release failed');
  }

  /**
   * Write a resend once the write of the resend before it settled, so a transport whose write settles when its buffer
   * took the bytes meets each resend with that buffer drained. The last written resend ends the resend phase.
   */
  private async resend(packet: ClientPacket): Promise<void> {
    const write = async () => {
      // Only a PUBCOMP that arrives from here on answers this PUBREL.
      if (packet.cmd === 'pubrel') this.outbound?.released(packet.messageId);
      await this.sendIdentified(packet, 'MQTT publication send failed');
    };
    const sent =
      this.resending === undefined
        ? write()
        : this.resending.then(async () => {
            if (this.writesEnded) throw this.writesEnded;
            await write();
          });
    this.resending = sent.catch(() => {});
    await sent;
    const phase = this.resendPhase;
    if (phase !== undefined && --phase.unwritten === 0) this.endResendPhase();
  }

  /** Let the publications that waited for the resends go out. */
  private endResendPhase(): void {
    const phase = this.resendPhase;
    if (phase === undefined) return;
    this.resendPhase = undefined;
    this.resending = undefined;
    // The QoS 0 publications that waited go out first, then the queued QoS 1 and QoS 2 publications in their call order.
    for (const { write } of phase.waiting) write();
    this.outbound?.releaseQueued();
  }

  /**
   * Write a QoS 0 publication once every resend was written. Its write deadline starts then. It keeps its admission
   * reservation while it waits, so memory stays bounded, and a session end rejects it and returns the reservation.
   */
  private async afterResends(write: () => Promise<void>, release: () => void): Promise<void> {
    const phase = this.resendPhase;
    if (phase === undefined) {
      await this.qosZeroWrites.run(write, release);
      return;
    }
    await new Promise<void>((resolve, reject) => {
      phase.waiting.push({
        write: () => {
          this.qosZeroWrites.run(write, release).then(resolve, reject);
        },
        fail: (error) => {
          release();
          reject(error);
        },
      });
    });
  }

  /**
   * Stop every resend and waiting QoS 0 write that has not gone out, before DISCONNECT or at a session end. The stored
   * publications stay stored for a later resume.
   */
  private endWrites(error: Readonly<Error>): void {
    this.delivery?.retire();
    this.writesEnded ??= error;
    this.transport.nativeDrain?.stop(error);
    const phase = this.resendPhase;
    this.resendPhase = undefined;
    for (const { fail } of phase?.waiting ?? []) fail(error);
  }

  /** `disconnect()` dropped resends that had not started, so the phase ends once the started ones are written. */
  private dropResends(count: number): void {
    const phase = this.resendPhase;
    if (phase === undefined || count === 0) return;
    phase.unwritten -= count;
    if (phase.unwritten === 0) this.endResendPhase();
  }

  // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost performance. An async method allocates a second promise and a suspended call for every QoS 1 and QoS 2 publish. docs/measurements.md#fewer-objects-per-publish records the cost.
  private sendIdentified(packet: ClientPacket, fallback: string, wait?: boolean, topicBytes?: number): Promise<void> {
    let sent: Promise<void>;
    try {
      sent = this.sendPacket(packet, wait, topicBytes);
    } catch (reason) {
      // A transport can throw instead of returning a rejected promise. Both end the session.
      sent = Promise.reject(transportFailure(reason, fallback));
    }
    return sent.then(
      () => {
        this.wrote = true;
      },
      (reason: unknown) => {
        this.refuseIdentified(packet, fallback, reason);
      },
    );
  }

  /** A PUBLISH that only the write budget refused rejects alone. Any other failed write ends the session. */
  private refuseIdentified(packet: ReadonlyDeep<ClientPacket>, fallback: string, reason: unknown): never {
    // Closing withdrew an admitted write before submission. The stored exchange stays for a resume.
    if (this.writesEnded !== undefined && reason === this.writesEnded) throw this.writesEnded;
    const failure = transportFailure(reason, fallback);
    if (packet.cmd !== 'publish' || (packet.qos !== 1 && packet.qos !== 2) || takeNativeBudgetFailure(packet, reason) === undefined)
      void this.abort(failure).catch(() => {});
    else if (packet.dup !== true) this.session?.forget(packet.messageId);
    else {
      const conflict = new MqttError('ERR_MQTT_SESSION_CONFLICT', 'Stored MQTT publication does not fit the write budget', {
        reasonCode: 0,
        cause: failure,
      });
      void this.abort(conflict, 0).catch(() => {});
      throw conflict;
    }
    throw failure;
  }

  async reauthenticate(options?: Readonly<ReauthenticateOptions>): Promise<void> {
    if (this.failure || this.closing) throw this.failure ?? closingError();
    if (!this.authentication) throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'No MQTT authentication method was negotiated');
    await this.authentication.renew(options);
  }

  async ping(): Promise<void> {
    if (this.closing) throw closingError();
    await (this.automaticPing ?? this.exchangePing());
  }

  private async exchangePing(background = false): Promise<void> {
    if (this.closing && (!background || !this.drainingPublications)) throw closingError();
    await this.exchange({ cmd: 'pingreq' }, (ack) => ack.cmd === 'pingresp', background);
  }

  /**
   * MQTT-3.1.2-20 allows at most the Keep Alive between two packets. The idle limit is three quarters of it, so a late
   * timer and a slow write still fit. A write only sets a flag, because reading the clock would add to the cost of each
   * message. The timer looks at the flag every quarter of the interval. A write that it finds came after the check before,
   * so the idle time counts from that check, or from a later PINGREQ.
   */
  private startKeepAlive(intervalMs: number, connectAt: number): void {
    this.keepAlive = { idleLimitMs: intervalMs * 0.75, checkMs: intervalMs * 0.25, checkedAt: connectAt, idleSince: connectAt };
    this.scheduleKeepAlive();
  }

  private scheduleKeepAlive(): void {
    const { keepAlive } = this;
    if (!keepAlive) return;
    const idleLeft = keepAlive.idleSince + keepAlive.idleLimitMs - performance.now();
    const timer = setTimeout(
      () => {
        this.checkKeepAlive();
      },
      Math.max(0, Math.ceil(Math.min(idleLeft, keepAlive.checkMs))),
    );
    keepAlive.timer = timer;
    // The connection keeps a Node process running. This timer does not.
    if (typeof timer === 'object') timer.unref();
  }

  private checkKeepAlive(): void {
    const { keepAlive } = this;
    if (!keepAlive) return;
    const now = performance.now();
    if (this.wrote || this.qosZeroWrites.wrote) {
      this.wrote = false;
      this.qosZeroWrites.wrote = false;
      keepAlive.idleSince = Math.max(keepAlive.checkedAt, this.pingAt);
    }
    keepAlive.checkedAt = now;
    if (now - keepAlive.idleSince >= keepAlive.idleLimitMs) {
      if (this.pendingAck) {
        void this.abort(new MqttError('ERR_MQTT_TIMEOUT', 'MQTT Keep Alive deadline expired')).catch(() => {});
        return;
      }
      // Starting the automatic PINGREQ begins the next interval.
      keepAlive.idleSince = now;
      // Publish the owner before sending so a call from a diagnostic or transport callback can join it.
      this.automaticPing = Promise.resolve().then(async () => {
        try {
          await this.exchangePing(true);
        } finally {
          this.automaticPing = undefined;
        }
      });
      void this.automaticPing.catch(() => {});
    }
    this.scheduleKeepAlive();
  }

  private stopKeepAlive(): void {
    clearTimeout(this.keepAlive?.timer);
    this.keepAlive = undefined;
  }

  // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost developer experience. `disconnect` returns the one stored closing promise to every caller, and the test 'the first disconnect owns options before a getter calls disconnect again' in test/qos1-publish.test.ts relies on it. An async method would return a new promise for each call.
  disconnect(options?: Readonly<DisconnectOptions>): Promise<void> {
    if (this.closing !== undefined) return this.closing;
    const { promise: closing, resolve: resolveClose, reject: rejectClose } = Promise.withResolvers<void>();
    this.closing = closing;
    let timeout: number | undefined;
    let reasonCode: DisconnectOptions['reasonCode'];
    try {
      if (!this.failure) {
        const { drain = true, drainTimeoutMs, reasonCode: code } = options ?? {};
        const validatedTimeout = drainTimeoutMs === undefined ? this.timeoutMs : resolveTimeout(drainTimeoutMs);
        timeout = drain ? validatedTimeout : undefined;
        reasonCode = disconnectReason(code);
      }
    } catch (cause) {
      if (!this.failure) {
        this.closing = undefined;
        rejectClose(invalidOption(cause, 'Invalid MQTT disconnect options'));
        return closing;
      }
    }
    this.drainingPublications = timeout !== undefined && (this.outbound?.hasActive === true || this.durableTurns !== undefined);
    if (!this.drainingPublications) this.stopKeepAlive();
    const error = closingError();
    this.authentication?.retire(error);
    this.session?.sender?.stop();
    this.publications.stop(error);
    this.dropResends(this.outbound?.stop(error) ?? 0);
    this.delivery?.close();
    this.inboundQueue.clear();
    this.inboundRoutes.clear();
    void Promise.resolve()
      .then(async () => this.end(timeout, reasonCode))
      .then(resolveClose, rejectClose);
    return closing;
  }

  status(): SessionStatus {
    const { failure, closing } = this;
    const live = failure === undefined;
    return Object.freeze({
      state: live ? (closing === undefined ? 'active' : 'closing') : 'ended',
      publishing: Object.freeze({
        ...(live ? this.publications.status : { pending: 0, pendingBytes: 0, waiting: 0, waitingBytes: 0 }),
        activeExchanges: live ? (this.outbound?.activeCount ?? 0) : 0,
      }),
      receiving: Object.freeze({
        receiveMaximumUsed: live ? this.inboundOutstanding : 0,
        queued: live ? (this.delivery?.queued ?? this.inboundQueue.size) : 0,
      }),
    });
  }

  async abort(error: Readonly<Error>, disconnectReason?: number, origin?: 'handler'): Promise<void> {
    // The handlers of these messages succeeded, so the broker should not send them again after a resume.
    this.acknowledgments.end();
    this.forcedClose ??= Promise.resolve().then(async () => {
      this.acknowledgments.last(this.submitAcknowledgments.bind(this));
      if (disconnectReason !== undefined) await this.reportProtocolError(disconnectReason);
      await this.transport.close(true);
    });
    try {
      this.fail(error, origin);
    } finally {
      await this.forcedClose;
    }
  }

  /** MQTT-3.2.0-1: the broker sends CONNACK before any packet other than AUTH. */
  private rejectBeforeConnack(command: string): void {
    // A CONNACK that failed a check already decides how the attempt ends.
    if (this.connackReceived) return;
    this.rejectProtocolInput(new ProtocolInputError('MQTT ' + command.toUpperCase() + ' arrived before CONNACK', 0x82));
  }

  private rejectProtocolInput(error: Readonly<Error & { reasonCode: number }>): void {
    if (this.failure) return;
    // MQTT-3.1.0-1 requires CONNECT first. While opening, a session file can still be preparing that exchange.
    // MQTT-3.14.4-1 ends replies at the DISCONNECT write, so an error during the drain can still give its reason.
    const started = this.activation !== 'opening' || this.pendingAck !== undefined;
    const notice = started && !this.writesEnded && this.publications.packetLimit >= 3 ? error.reasonCode : undefined;
    void this.abort(error, notice).catch(() => {});
  }

  private async reportProtocolError(reasonCode: number): Promise<void> {
    try {
      const sent = this.sendPacket({ cmd: 'disconnect', reasonCode });
      // Section 3.1.4 allows this after CONNECT. The peer may not speak MQTT, so a stalled write must not hold
      // connect() open. A normal DISCONNECT for a missing session still gets time to reach the broker.
      if (this.activation === 'opening' && reasonCode !== 0) void sent.catch(ignore);
      else await timedOut(sent, this.timeoutMs);
    } catch {
      // The first protocol failure remains the public cause if DISCONNECT cannot be sent.
    }
  }

  private async end(drainTimeoutMs: number | undefined, reasonCode: DisconnectOptions['reasonCode']): Promise<void> {
    try {
      const outbound = this.outbound;
      const turns = this.durableTurns;
      const until = drainTimeoutMs !== undefined && turns !== undefined ? performance.now() + drainTimeoutMs : 0;
      if (drainTimeoutMs !== undefined && outbound?.hasActive === true)
        await outbound.waitForActive(drainTimeoutMs, this.session?.commit !== undefined);
      // A packet that arrived in the same turn as disconnect() scheduled its answer on the next microtask.
      await Promise.resolve();
      // A commit can hold back PUBREC or PUBCOMP. A second reply can join the chain during the wait.
      while (until > 0 && !this.failure && turns?.delivery !== undefined) {
        const remaining = until - performance.now();
        if (remaining <= 0 || (await timedOut(turns.delivery, remaining))) break;
      }
      this.drainingPublications = false;
      this.stopKeepAlive();
      this.acknowledgments.end();
      this.acknowledgments.last(this.submitAcknowledgments.bind(this));
      // MQTT-3.14.4-1: no packet may follow DISCONNECT.
      this.endWrites(closingError());
      await this.operations.run(async () =>
        this.sendPacket(reasonCode === undefined ? { cmd: 'disconnect' } : { cmd: 'disconnect', reasonCode }),
      );
      if (this.failure) throw this.failure;
    } catch (error) {
      const failure = transportFailure(error, 'MQTT disconnect failed');
      await this.abort(failure).catch(() => {});
      throw failure;
    }
    this.fail(new MqttError('ERR_MQTT_CLOSING', 'Client disconnected'), 'disconnect');
    await this.transport.close();
    // `disconnect()` resolves once the session state has made the last changes durable. The session has ended, so the
    // operation deadline rejects only this call.
    const released = this.released;
    if (released === undefined) return;
    try {
      if (await timedOut(released, this.timeoutMs)) throw new MqttError('ERR_MQTT_TIMEOUT', 'MQTT operation timed out');
    } catch (reason) {
      throw storeFailure(reason);
    }
  }

  private async exchange(
    packet: ClientPacket,
    matches: (ack: Acknowledgment) => boolean,
    background = false,
  ): Promise<Acknowledgment> {
    const failureBeforeExchange = this.failure;
    if (failureBeforeExchange) throw failureBeforeExchange;
    if (this.pendingAck) throw new MqttError('ERR_MQTT_CAPACITY', 'Another acknowledgment is pending');
    const ping = packet.cmd === 'pingreq';
    const ack = new Promise<Acknowledgment>((resolve) => {
      this.pendingAck = (reply) => {
        if (matches(reply)) resolve(reply);
      };
    });
    const answered = async (): Promise<Acknowledgment> => {
      const sent = this.sendPacket(packet).then(() => {
        this.wrote = true;
        if (ping) this.pingAt = performance.now();
        else this.authentication?.connected();
      });
      const [received] = await Promise.all([ack, sent]);
      return received;
    };
    try {
      if (packet.cmd !== 'connect') return await this.operations.run(answered, background ? 'auto-ping' : 'operation');
      const ended = new Promise<never>((_, reject) => {
        this.endAttempt = reject;
      });
      return await Promise.race([answered(), ended]);
    } catch (error) {
      const failure = transportFailure(error, ping ? 'MQTT ping failed' : 'MQTT connect failed');
      // Retire before freeing the acknowledgment slot. PINGRESP has no request ID.
      if (ping && !this.failure && (!background || !this.closing || this.drainingPublications)) {
        await this.abort(failure).catch(() => {});
      }
      throw failure;
    } finally {
      this.endAttempt = undefined;
      this.pendingAck = undefined;
    }
  }

  private operationExpired(deadlineOwner: DeadlineOwner): void {
    // The drain deadline and the DISCONNECT write own shutdown once it starts.
    if (
      this.closing &&
      (deadlineOwner === 'inbound-publish' ||
        deadlineOwner === 'outbound-publish' ||
        (deadlineOwner === 'auto-ping' && !this.drainingPublications))
    )
      return;
    void this.abort(new MqttError('ERR_MQTT_TIMEOUT', 'MQTT operation timed out')).catch(ignore);
  }

  private fail(error: Readonly<Error>, kind: 'error' | 'disconnect' | 'handler' = 'error'): void {
    if (this.failure) return;
    this.failure = error;
    this.authentication?.retire(error);
    this.publications.stop(error);
    // A SUBSCRIBE that was never written leaves the session, and the last commit has to include that.
    this.subscriptions.retire(error);
    const released = this.session?.release();
    // `end` waits for the last commit. After an error nothing waits for it, and that error stays the outcome.
    released?.catch(ignore);
    this.released = released;
    // Held QoS 1 and QoS 2 publications stay queued until retire rejects them.
    this.endWrites(error);
    this.drainingPublications = false;
    this.stopKeepAlive();
    this.inboundQueue.clear();
    this.inboundRoutes.clear();
    const uncertain = this.outbound?.retire(error, uncertainPublication);
    this.qosZeroWrites.retire(error);
    this.operations.retire(error);
    this.endAttempt?.(error);
    this.handlers?.retire(error);
    try {
      this.unlisten?.();
      this.reportConnection('retired');
    } finally {
      const observer = this.onSessionEnd;
      if (observer !== undefined) {
        queueMicrotask(() => {
          const event: SessionEnd = kind === 'disconnect' ? { kind } : sessionError(error, uncertain);
          if (kind === 'handler') handlerFailures.add(event);
          void notifyObserver(observer, event);
        });
      }
    }
  }

  private reportConnection(state: 'active' | 'retired'): Error | undefined {
    if (state === 'active' && this.failure) return this.failure;
    if (this.onDiagnostic) void notifyObserver(this.onDiagnostic, { kind: 'connection', state });
    return this.failure;
  }
}

// Each PUBLISH with properties has every property key, set or undefined, so the encoder sees one object shape for them.
function publishPacket(publication: OutgoingPublication, messageId?: number, dup = false): ClientPacket {
  const { topic, payload, retain, properties: p } = publication;
  if (messageId === undefined) {
    if (p === undefined) return { cmd: 'publish', topic, payload, retain };
    return {
      cmd: 'publish',
      topic,
      payload,
      retain,
      payloadFormatIndicator: p.payloadFormatIndicator,
      messageExpiryInterval: p.messageExpiryInterval,
      contentType: p.contentType,
      responseTopic: p.responseTopic,
      correlationData: p.correlationData,
      userProperties: p.userProperties,
    };
  }
  const qos = publication.qos ?? 1;
  if (p === undefined) return { cmd: 'publish', topic, payload, qos, messageId, dup, retain };
  return {
    cmd: 'publish',
    topic,
    payload,
    qos,
    messageId,
    dup,
    retain,
    payloadFormatIndicator: p.payloadFormatIndicator,
    messageExpiryInterval: p.messageExpiryInterval,
    contentType: p.contentType,
    responseTopic: p.responseTopic,
    correlationData: p.correlationData,
    userProperties: p.userProperties,
  };
}

type Transmit = ConstructorParameters<typeof OutboundQosOne<OutgoingPublication>>[2];
type Release = ConstructorParameters<typeof OutboundQosOne<OutgoingPublication>>[3];

function ignore(): void {}

/** A shutdown wait can outlive the session's operation timer. */
async function timedOut(work: Readonly<Promise<void>>, timeoutMs: number): Promise<boolean> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const deadline = new Promise<true>((resolve) => {
    timer = setTimeout(resolve, timeoutMs, true);
  });
  try {
    return (await Promise.race([work, deadline])) === true;
  } finally {
    clearTimeout(timer);
  }
}

function isQosTwo({ qos }: Readonly<Pick<OutgoingPublication, 'qos'>>): boolean {
  return qos === 2;
}

function uncertainPublication(
  { topic, qos, tag, outbox }: Readonly<Pick<OutgoingPublication, 'topic' | 'qos' | 'tag' | 'outbox'>>,
  messageId: number,
  acknowledged: boolean,
): UncertainPublication {
  return {
    topic,
    messageId,
    qos: qos ?? 1,
    acknowledged,
    ...(tag === undefined ? {} : { tag }),
    ...(outbox ? { outboxId: outbox.id } : {}),
  };
}

function sessionError(error: Readonly<Error>, uncertain: readonly UncertainPublication[] | undefined): SessionEnd {
  return uncertain === undefined || uncertain.length === 0 ? { kind: 'error', error } : { kind: 'error', error, uncertain };
}

/**
 * The error that a failed store ends the session with: its own Error, a plain Error with a value that is not one as the
 * cause, and a fatal copy of a non-fatal `MqttError`.
 */
function storeFailure(reason: unknown): Error {
  return endingFailure(reason instanceof Error ? reason : new Error('MQTT session state failed', { cause: reason }));
}

function closingError(): MqttError {
  return new MqttError('ERR_MQTT_CLOSING', 'Client is closing');
}

export async function connectPortable<Bytes extends Uint8Array = Uint8Array>(
  transport: PacketTransport<Bytes>,
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The client calls the methods of `options.session`, which change the stored session. A read-only parameter type would be false.
  options: PortableOptions<Bytes>,
  acceptConnection?: (connection: ReadonlyDeep<ConnectionInfo>) => void,
): Promise<ClientSession<Bytes>> {
  const client = new PortableClient(transport, options);
  let connection: ConnectionInfo;
  try {
    connection = await client.open(acceptConnection);
  } catch (error) {
    const failure = transportFailure(error, 'MQTT connect failed');
    await client.abort(failure).catch(() => {});
    throw failure;
  }
  const session: ClientSession<Bytes> = {
    connection,
    sessionState: client.sessionState,
    subscribe: async (topic: string, options?: Readonly<SubscribeOptions<Bytes>>) =>
      client.changeSubscription(topic, 'subscribe', options),
    subscribeMany: async (topics: readonly string[], options?: Readonly<SubscribeOptions<Bytes>>) =>
      client.changeSubscriptions(topics, 'subscribe', options),
    unsubscribe: async (topic: string) => client.changeSubscription(topic, 'unsubscribe'),
    unsubscribeMany: async (topics: readonly string[]) => client.changeSubscriptions(topics, 'unsubscribe'),
    publish: client.publish.bind(client),
    reauthenticate: client.reauthenticate.bind(client),
    ping: client.ping.bind(client),
    status: client.status.bind(client),
    disconnect: client.disconnect.bind(client),
  };
  Object.defineProperty(session, 'connection', { value: connection, enumerable: true, writable: false, configurable: false });
  return session;
}
