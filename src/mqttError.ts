import type { UserProperty } from './codec.js';

/** Stable reasons for an MQTT client rejection. Compare `error.code` instead of the message text. */
export type MqttErrorCode =
  | 'ERR_MQTT_CAPACITY'
  | 'ERR_MQTT_RECEIVE_LIMIT'
  | 'ERR_MQTT_TIMEOUT'
  | 'ERR_MQTT_REFUSED'
  | 'ERR_MQTT_PROTOCOL'
  | 'ERR_MQTT_BROKER_DISCONNECT'
  | 'ERR_MQTT_CLOSING'
  | 'ERR_MQTT_TRANSPORT'
  | 'ERR_MQTT_AUTHENTICATION'
  | 'ERR_MQTT_ABORTED'
  | 'ERR_MQTT_INVALID_ARGUMENT'
  | 'ERR_MQTT_SESSION_CONFLICT'
  | 'ERR_MQTT_SESSION_MISSING'
  | 'ERR_MQTT_SESSION_IN_USE'
  | 'ERR_MQTT_SESSION_STORE'
  | 'ERR_MQTT_NO_RESPONSE';

/** The optional fields of an `MqttError`. */
export interface MqttErrorDetails {
  /**
   * Whether the session ended. A rejection with `fatal: false` leaves an active session usable. Defaults to false for
   * `ERR_MQTT_CAPACITY` and `ERR_MQTT_INVALID_ARGUMENT` and to true for every other code.
   */
  readonly fatal?: boolean;
  /**
   * The MQTT reason code that the broker sent, or the DISCONNECT reason for what the client found. The client does not send
   * that DISCONNECT before it accepted CONNACK or once it is disconnecting.
   */
  readonly reasonCode?: number;
  /** The MQTT 5 Reason String the broker sent. */
  readonly reasonString?: string;
  /** The MQTT 5 User Properties the broker sent, in wire order. */
  readonly userProperties?: readonly UserProperty[];
  /** The other servers that the broker named in a refused CONNACK or in DISCONNECT, as one text. The client never connects to them. */
  readonly serverReference?: string;
  /** The error that led to this one. */
  readonly cause?: unknown;
}

const nonFatalByDefault: ReadonlySet<MqttErrorCode> = new Set(['ERR_MQTT_CAPACITY', 'ERR_MQTT_INVALID_ARGUMENT']);

/** A client rejection with a stable `code`. */
export class MqttError extends Error {
  // Declared first, so the own keys keep the order name, code, fatal, as with the earlier constructor assignment.
  /** `MqttError`, or a more specific name such as `AbortError`. */
  override name = 'MqttError';
  /** The stable reason of the error. Compare it instead of the message. */
  readonly code: MqttErrorCode;
  /** Whether the session ended. */
  readonly fatal: boolean;
  // The optional fields are declared without a runtime field, so an error that lacks one has no such key.
  /** The MQTT reason code, from the broker or for what the client found. */
  declare readonly reasonCode?: number;
  /** The text that the broker sent with the reason code, for logs. */
  declare readonly reasonString?: string;
  /** The User Properties that the broker sent, in wire order. */
  declare readonly userProperties?: readonly UserProperty[];
  /** The other servers that the broker named. The client never connects to them. */
  declare readonly serverReference?: string;
  /** The error that led to this one. */
  declare readonly cause?: unknown;

  /** Create an error with this code. `details` sets the optional fields. */
  constructor(code: MqttErrorCode, message: string, details: Readonly<MqttErrorDetails> = {}) {
    super(message);
    this.code = code;
    this.fatal = details.fatal ?? !nonFatalByDefault.has(code);
    if (details.reasonCode !== undefined) this.reasonCode = details.reasonCode;
    if (details.reasonString !== undefined) this.reasonString = details.reasonString;
    if (details.userProperties !== undefined) this.userProperties = details.userProperties;
    if (details.serverReference !== undefined) this.serverReference = details.serverReference;
    if (details.cause !== undefined) this.cause = details.cause;
  }
}

/** Whether `error` is an `MqttError`. With a code, it also narrows `error.code` to that code. */
export function isMqttError<Code extends MqttErrorCode>(error: unknown, code: Code): error is MqttError & { readonly code: Code };
/** Whether `error` is an `MqttError`, and one with this code when you pass a code. */
export function isMqttError(error: unknown, code?: MqttErrorCode): error is MqttError;
export function isMqttError(error: unknown, code?: MqttErrorCode): error is MqttError {
  return error instanceof MqttError && (code === undefined || error.code === code);
}

// The package entries export MqttError and isMqttError only. The class and helpers below are internal.

/** A packet over `maxPacketBytes`. `reasonCode` is the DISCONNECT reason when CONNECT announced the limit: Packet too large. */
export class PacketLimitError extends MqttError {
  declare readonly code: 'ERR_MQTT_RECEIVE_LIMIT';
  declare readonly reasonCode: 0x95;

  constructor() {
    super('ERR_MQTT_RECEIVE_LIMIT', 'MQTT packet allocation limit exceeded', { reasonCode: 0x95 });
  }
}

/** `reason` when it is an Error. Otherwise an ERR_MQTT_TRANSPORT error that keeps the value as its cause. */
export function transportFailure(reason: unknown, message: string): Error {
  return reason instanceof Error ? reason : new MqttError('ERR_MQTT_TRANSPORT', message, { cause: reason });
}

/**
 * The error a session ends with. A callback can rethrow a non-fatal rejection, such as ERR_MQTT_CAPACITY from its own
 * publish. That error becomes a fatal copy with the original as its cause, because the session no longer accepts work.
 */
export function endingFailure(error: Readonly<Error>): Readonly<Error> {
  if (!(error instanceof MqttError) || error.fatal) return error;
  const { code, message, reasonCode, reasonString, userProperties, serverReference } = error;
  return new MqttError(code, message, {
    fatal: true,
    reasonCode,
    reasonString,
    userProperties,
    serverReference,
    cause: error,
  });
}

/**
 * A validation failure for an option that has its own code, such as the Will or the disconnect() options. The message stays
 * the same, and the original error is the cause.
 */
export function invalidOption(cause: unknown, fallback: string): MqttError {
  if (cause instanceof MqttError) return cause;
  return new MqttError('ERR_MQTT_INVALID_ARGUMENT', cause instanceof Error ? cause.message : fallback, { cause });
}
