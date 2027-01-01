import type { ReauthenticateOptions } from './authBinding.js';
import type { SessionState } from './sessionState.js';
import type { PublishMessage } from './messageProperties.js';
import type { PublicationTag, PublishProperties } from './publication.js';
import type { SubscriptionFlags } from './subscriptionFlags.js';
import type { MqttError } from './mqttError.js';
/**
 * A QoS 1 or QoS 2 publication the session had written when it ended before its publish promise settled. The publish
 * promise rejected with the session's error. Unless `acknowledged` is true, the broker may or may not have it. The client
 * continues its exchange only when a later connection with the same session state resumes the session.
 */
export interface UncertainPublication {
  /** The topic it was published to. */
  readonly topic: string;
  /** The Packet Identifier it was sent with. */
  readonly messageId: number;
  /** The QoS it was published with. */
  readonly qos: 1 | 2;
  /**
   * True when the broker accepted the publication. At QoS 1 that is a PUBACK with a reason below 0x80 that arrived before
   * the write settled. At QoS 2 it is a PUBREC with a reason below 0x80. The broker then has the message, but the
   * exchange did not finish, and a broker may wait for the PUBREL before it sends the message to subscribers. A resumed
   * session sends that PUBREL again. False when no PUBACK or PUBREC arrived, or when it refused the publication.
   */
  readonly acknowledged: boolean;
  /** The `tag` of its publish call. Absent when the call had none. */
  readonly tag?: string;
  /** A local outbox ID, present only for work the outbox still owns. */
  readonly outboxId?: string;
}

/**
 * A stored QoS 1 or QoS 2 publication that the client gave up, because the broker no longer has the session. When
 * `acknowledged` is false the client hands over its copy, so `publish(topic, payload, options)` sends the message again.
 * When it is true the broker has the message, and the client dropped the payload at the PUBREC.
 */
export type DroppedPublication = Omit<UncertainPublication, 'acknowledged' | 'qos' | 'outboxId'> &
  (
    | {
        readonly acknowledged: false;
        readonly qos: 1 | 2;
        /** The bytes that the publication was sent with. They belong to the receiver of the event. */
        readonly payload: Uint8Array;
        /** What the publication was sent with: its QoS, tag, retain flag and properties. */
        readonly options: PublishProperties & PublicationTag & { qos: 1 | 2 };
      }
    | { readonly acknowledged: true; readonly qos: 2; readonly payload?: never; readonly options?: never }
  );

/**
 * Why a session ended. `uncertain` lists the QoS 1 and QoS 2 publications in flight, and is absent when there were none.
 * When a handler ends the session, `error` holds the Error it threw. A non-fatal `MqttError` becomes a fatal copy
 * whose `cause` is the original. A plain Error wraps any other thrown value as its `cause`.
 */
export type SessionEnd =
  | Readonly<{ kind: 'disconnect' }>
  | Readonly<{
      kind: 'error';
      /** Why the session ended. */
      error: Readonly<Error>;
      /** The publications whose outcome is unknown. Absent when there were none. */
      uncertain?: readonly UncertainPublication[];
    }>;

/** Receives the end of a session. The client calls it once for each session. */
export type SessionEndObserver = (this: void, event: SessionEnd) => void | Promise<void>;

/**
 * Publish options. A signal that is already aborted rejects the call before anything is sent. At QoS 1 and QoS 2 a later
 * abort withdraws a publication that is still queued. At QoS 0 a later abort has no effect.
 */
export interface PublishOptions extends PublishProperties, PublicationTag {
  /**
   * 0 sends the message once without an acknowledgment. 1 waits for the broker's PUBACK. 2 waits for the PUBCOMP that ends
   * the PUBLISH, PUBREC, PUBREL and PUBCOMP exchange, and the promise rejects with `ERR_MQTT_REFUSED` when the PUBREC
   * carries a reason of 0x80 or above. Defaults to 0.
   */
  qos?: 0 | 1 | 2;
  /** Wait for space in the publication pool and the native write budget. Defaults to false. */
  wait?: boolean;
  /** Cancels the publish while it is still queued. */
  signal?: AbortSignal;
}

/** A received PUBLISH. `qos` is the QoS the broker delivered it with, and it tells the three members apart. */
export type ReceivedMessage<Bytes extends Uint8Array = Uint8Array> =
  | PublishMessage<Bytes>
  | QosOneMessage<PublishMessage<Bytes>>
  | QosTwoMessage<PublishMessage<Bytes>>;

/**
 * Receives messages, either of one subscription or, as the client option, those that no subscription handler takes. Every
 * handler gets its own message, so it may change the fields and the bytes. At QoS 1 and QoS 2 the client acknowledges the message after every handler of it returned or its promise
 * fulfilled. A handler that throws or rejects ends the session at every QoS.
 *
 * A function that returns another value, such as `(message) => list.push(message)`, is a handler too. The return type
 * `void | Promise<void>` would refuse it.
 */
export type MessageHandler<Bytes extends Uint8Array = Uint8Array> =
  | ((this: void, message: ReceivedMessage<Bytes>) => void)
  | ((this: void, message: ReceivedMessage<Bytes>) => Promise<void>);

/** Subscribe options. */
export type SubscribeOptions<Bytes extends Uint8Array = Uint8Array> = SubscriptionFlags & {
  /**
   * The highest QoS the broker may deliver at. 1 and 2 need `onMessage` here or in the client options. Defaults to 0.
   */
  qos?: 0 | 1 | 2;
  /**
   * Receives the messages of this subscription instead of `onMessage` in the client options. That one receives every
   * message that no subscription handler takes. The client chooses the handler when a message arrives, so a message that
   * arrived before the UNSUBACK can reach it later. A later `subscribe()` with the same filter replaces the handler, or
   * removes it when it names none.
   */
  onMessage?: MessageHandler<Bytes>;
};

/** How `disconnect()` treats publications without an answer, and the reason that it sends to the broker. */
export interface DisconnectOptions {
  /** Wait for active QoS 1 and QoS 2 exchanges before writing DISCONNECT. Defaults to true. */
  drain?: boolean;
  /** Maximum drain time in milliseconds. Defaults to `timeoutMs`. */
  drainTimeoutMs?: number;
  /** 0 is normal disconnection. 4 asks the broker to publish its configured Will. Defaults to 0. */
  reasonCode?: 0 | 4;
}

/** A received QoS 1 PUBLISH. The client acknowledges it after its handlers fulfilled. */
export type QosOneMessage<Message> = Omit<Message, 'cmd' | 'qos' | 'messageId' | 'dup'> & {
  cmd: 'publish';
  qos: 1;
  /** The Packet Identifier. */
  messageId: number;
  /** True when the broker sends this PUBLISH again after a resumed session. The client can still receive it for the first time. */
  dup: boolean;
};

/**
 * A received QoS 2 PUBLISH. The client answers it with PUBREC after its handlers fulfilled.
 */
export type QosTwoMessage<Message> = Omit<Message, 'cmd' | 'qos' | 'messageId' | 'dup'> & {
  cmd: 'publish';
  qos: 2;
  /** The Packet Identifier. */
  messageId: number;
  /** True when the broker sends this PUBLISH again after a resumed session. The client can still receive it for the first time. */
  dup: boolean;
};

/**
 * What a session holds at one moment, in numbers only. It has no topic, payload or credential, so an application can log
 * it or show it in a health check. The numbers are 0 after the session ended.
 */
export interface SessionStatus {
  /** `closing` from the call of `disconnect()` until the session ended. */
  readonly state: 'active' | 'closing' | 'ended';
  /** The messages that the application sends. */
  readonly publishing: {
    /**
     * The publications of every QoS that the client accepted and has not finished. The limit is `maxPendingPublishes`. The
     * publications that a resumed session continues count too and can exceed it.
     */
    readonly pending: number;
    /** The bytes that they take of `maxPendingPublishBytes`. */
    readonly pendingBytes: number;
    /** The calls of `publish` with `wait: true` that wait for room. The limit is `maxWaitingPublishes`. */
    readonly waiting: number;
    /** The bytes that they take of `maxWaitingPublishBytes`. */
    readonly waitingBytes: number;
    /**
     * The QoS 1 and QoS 2 exchanges that have started and not ended. New ones wait while this number has reached the
     * `receiveMaximum` of the connection. A QoS 2 exchange that a resumed session continues after its PUBREC can exceed it.
     */
    readonly activeExchanges: number;
  };
  /** The messages that the broker sends. */
  readonly receiving: {
    /**
     * The QoS 1 and QoS 2 messages that take a place in the `receiveMaximum` option. A QoS 1 message leaves with its PUBACK
     * and a QoS 2 message with its PUBCOMP. At the limit the broker sends no more of them.
     */
    readonly receiveMaximumUsed: number;
    /** The messages among them whose delivery has not started. */
    readonly queued: number;
  };
}

/**
 * One connection that the broker accepted. After it ended, it never connects again.
 *
 * `Bytes` is the payload type that subscription handlers receive, `Buffer` for the Node clients. `out` keeps a browser
 * session from passing for one that hands out a `Buffer`. The compiler compares the parameters of a method too loosely to
 * see that without it.
 */
export interface ClientSession<out Bytes extends Uint8Array = Uint8Array> {
  /** The limits and properties from the CONNACK of the broker. */
  readonly connection: ConnectionInfo;
  /** The supplied state, or the state the client made for a positive effective Session Expiry Interval. */
  readonly sessionState?: SessionState | undefined;
  /**
   * Subscribe to one topic filter and wait for the SUBACK. QoS 1 and QoS 2 need a message handler, here or in the client
   * options. When the broker refuses the filter, the call rejects with `ERR_MQTT_REFUSED` and the session goes on.
   */
  subscribe(topic: string, options?: Readonly<SubscribeOptions<Bytes>>): Promise<SubscribeResult>;
  /**
   * End the subscription to one topic filter and wait for the UNSUBACK. Pass the same filter as to `subscribe()`. A message
   * that arrived before the UNSUBACK can still reach the handler.
   */
  unsubscribe(topic: string): Promise<UnsubscribeResult>;
  /**
   * Send a PUBLISH. A string payload is sent as UTF-8. A Uint8Array payload and Correlation Data are written as given, so
   * do not change their bytes before the returned promise settles. QoS 0 returns no value. QoS 1 and 2 return the broker's answer.
   */
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The transport receives the caller's writable payload without copying it (packetTransport in test/types/mutable-contracts.ts). A read-only type would be false.
  publish(topic: string, payload: string | Uint8Array, options?: Readonly<PublishOptions & { qos?: 0 }>): Promise<void>;
  /**
   * Send a PUBLISH at QoS 1 or QoS 2 and wait for the answer of the broker. Do not change the bytes of the payload or of
   * the Correlation Data before the promise settles. When the broker refuses the message, the call rejects with
   * `ERR_MQTT_REFUSED`.
   */
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The transport receives the caller's writable payload without copying it (packetTransport in test/types/mutable-contracts.ts). A read-only type would be false.
  publish(topic: string, payload: string | Uint8Array, options: Readonly<PublishOptions & { qos: 1 | 2 }>): Promise<PublishResult>;
  /**
   * Send a PUBLISH whose QoS is known only when the code runs. Do not change the bytes of the payload or of the Correlation
   * Data before the promise settles. QoS 0 returns no value. QoS 1 and QoS 2 return the answer of the broker.
   */
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The client hands `payload` to `PacketTransport.send` inside a `ClientPacket` without a copy, and a custom transport receives that packet with a writable payload (`packetTransport` in test/types/mutable-contracts.ts). A read-only parameter type here would promise the caller more than the client can keep. For `options`, the only type the rule accepts is `ReadonlyDeep<PublishOptions>`, and `ReadonlyDeep` is not exported, so a consumer who reads the declaration of `publish` would meet a type they cannot import and would have to copy its definition.
  publish(topic: string, payload: string | Uint8Array, options?: Readonly<PublishOptions>): Promise<void | PublishResult>;
  /** Renew authentication on this connection with the method offered in CONNECT. */
  reauthenticate(options?: Readonly<ReauthenticateOptions>): Promise<void>;
  /**
   * Check that the broker still answers. The call sends PINGREQ and waits for PINGRESP. During an automatic ping every call
   * waits for that ping. While the ping of another call waits for its answer, the call rejects with `ERR_MQTT_CAPACITY`, and
   * the session goes on. Without an answer within `timeoutMs` the call rejects with `ERR_MQTT_TIMEOUT`, and the session ends.
   *
   * The client sends the pings for `keepAlive` by itself.
   */
  ping(): Promise<void>;
  /** What the session holds at this moment. Each call returns a new frozen object. It never throws. */
  status(): SessionStatus;
  /**
   * End the session. New calls and queued publications reject with `ERR_MQTT_CLOSING`. By default the client waits up to
   * `timeoutMs` for the QoS 1 and QoS 2 publications that it already started to send. Then it writes DISCONNECT and closes
   * the connection. A call with invalid options rejects and leaves the session open. Once the session is closing, later
   * calls ignore their options and return the same promise.
   */
  disconnect(options?: Readonly<DisconnectOptions>): Promise<void>;
}

/** A client for one connection. To connect again, create a new one or use `createReconnectingClient`. */
export interface ClientFactory<Bytes extends Uint8Array = Uint8Array> {
  /**
   * The state of the session this factory accepted. Still available after close, even if the connection failed
   * after CONNACK before `connect()` resolved. Use its `clientId` and `cleanStart: false` to resume it.
   */
  readonly sessionState?: SessionState | undefined;
  /**
   * Open the connection and log in. The promise fulfills when the session is ready to use. Every call returns the same
   * promise.
   */
  connect(): Promise<ClientSession<Bytes>>;
}
import type { UserProperty } from './wireProperties.js';

/** The frozen snapshot of a successful CONNACK, with MQTT defaults for the properties the broker left out. */
export interface ConnectionInfo {
  /** The method verified during the initial exchange. Absent without enhanced authentication. */
  readonly authenticationMethod?: string;
  /** The client identifier of the connection: the Assigned Client Identifier when CONNECT sent an empty one. */
  readonly clientId: string;
  /**
   * The CONNACK Session Present flag. True only after CONNECT sent Clean Start false and the broker resumed the session it
   * kept for the client identifier.
   */
  readonly sessionPresent: boolean;
  /**
   * The Session Expiry Interval in effect, in seconds: the value the broker sent in CONNACK, or else the value CONNECT
   * sent, or else 0. With 0 the broker ends the session when the connection closes.
   */
  readonly sessionExpiryInterval: number;
  /**
   * How many QoS 1 and QoS 2 publications may wait for their PUBACK or PUBCOMP at once. 65,535 when the broker sent none.
   */
  readonly receiveMaximum: number;
  /** The highest QoS the broker accepts. 2 when the broker sent none. A publish with a higher QoS rejects. */
  readonly maximumQos: 0 | 1 | 2;
  /**
   * The Maximum Packet Size the broker sent, in bytes. Absent when the broker set none. The client rejects a PUBLISH,
   * SUBSCRIBE or UNSUBSCRIBE larger than it with `ERR_MQTT_CAPACITY` before writing it.
   */
  readonly maximumPacketSize?: number;
  /** Whether the broker accepts retained messages. True when the broker sent no Retain Available. */
  readonly retainAvailable: boolean;
  /**
   * The Keep Alive in effect, in seconds: the Server Keep Alive when the broker sent one, or else the `keepAlive` of
   * CONNECT. When above 0, the client sends PINGREQ before three quarters of it passed without a write.
   */
  readonly keepAlive: number;
  /** The Server Keep Alive the broker sent in CONNACK, in seconds. 0 when absent. */
  readonly serverKeepAlive: number;
  /** The highest Topic Alias the broker accepts from the client, 0 when absent. */
  readonly topicAliasMaximum: number;
  /** Whether the broker accepts wildcard filters. True when absent. */
  readonly wildcardSubscriptionAvailable: boolean;
  /** Whether the broker accepts Subscription Identifiers. True when absent. */
  readonly subscriptionIdentifiersAvailable: boolean;
  /** Whether the broker accepts `$share/` filters. True when absent. */
  readonly sharedSubscriptionAvailable: boolean;
  /** The Response Information the broker sent. */
  readonly responseInformation?: string;
  /** The Server Reference the broker sent. The client does not follow it. */
  readonly serverReference?: string;
  /** The User Properties the broker sent, frozen, in wire order. */
  readonly userProperties?: readonly UserProperty[];
}

/**
 * The PUBACK at QoS 1 or the PUBREC at QoS 2. At QoS 2 the call waits for PUBCOMP before returning this answer.
 */
export interface PublishResult {
  /** 0 means success. 16 means the broker accepted the message but found no matching subscribers. */
  readonly reasonCode: 0 | 16;
  /** The text that the broker sent with its answer, for logs. */
  readonly reasonString?: string;
  /** The User Properties of the answer, in wire order. */
  readonly userProperties?: readonly UserProperty[];
}

/** The answer of the broker to an accepted subscription. */
export interface SubscribeResult {
  /** The QoS the broker granted, at most the requested QoS. */
  readonly grantedQos: 0 | 1 | 2;
  /** The SUBACK reason code, equal to the granted QoS. */
  readonly reasonCode: 0 | 1 | 2;
  /** The text that the broker sent with its answer, for logs. */
  readonly reasonString?: string;
  /** The User Properties of the answer, in wire order. */
  readonly userProperties?: readonly UserProperty[];
}

/** The outcome of one filter of `subscribeMany`. */
export type SubscribeOutcome = Readonly<
  {
    /** The topic filter. */
    topic: string;
  } & (
    | {
        /** The SUBACK result. */
        result: SubscribeResult;
      }
    | {
        /** The `ERR_MQTT_REFUSED` that `subscribe()` rejects with when the broker refused this filter. */
        error: MqttError;
      }
  )
>;

/** The answer of the broker to `unsubscribe()`. */
export interface UnsubscribeResult {
  /** 0 means that the subscription ended. 17 means that the broker had no subscription for the filter. */
  readonly reasonCode: 0 | 17;
  /** The text that the broker sent with its answer, for logs. */
  readonly reasonString?: string;
}
