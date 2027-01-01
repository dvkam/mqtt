import type { PacketTransport, ReceivedPacket } from './portable.js';
import type { ReadonlyDeep } from './util/bytes.js';
import type { BrokerPacket, ClientPacket } from './wireCodec.js';
import { MqttError } from './mqttError.js';

const brand = Symbol('Authentication');

/** Reconnect can retry these two failures without retrying a rejected proof or an invalid provider result. */
export class RetryableOpeningError extends MqttError {
  constructor(code: 'ERR_MQTT_AUTHENTICATION' | 'ERR_MQTT_CAPACITY', message: string) {
    super(code, message, { fatal: true });
  }
}

/**
 * A failure of an exchange that this package wrote. Its message holds no secret, so the client copies it to the error that
 * the application gets. The application never gets this object. It could otherwise change the message and throw it again.
 */
export class AuthenticationFailure extends Error {}

/** One reusable provider configuration. Each connection and each renewal has a fresh exchange. */
export interface Authentication {
  readonly [brand]: true;
}

/** How long a renewal of the login may take, and a signal that cancels it. */
export interface ReauthenticateOptions {
  /** Aborting a renewal after its first AUTH closes the connection. */
  signal?: Readonly<AbortSignal>;
  /** How long the entire renewal may take. Defaults to the client timeoutMs. */
  timeoutMs?: number;
}

export type AuthReceive = Extract<BrokerPacket, { cmd: 'auth' }>;
type Connack = Extract<BrokerPacket, { cmd: 'connack' }>;
type First = Pick<Extract<ClientPacket, { cmd: 'connect' }>, 'authenticationMethod' | 'authenticationData' | 'userProperties'>;

export interface AuthHost {
  readonly clientId: string;
  readonly timeoutMs: number;
  readonly maxPacketBytes: number;
  readonly send: PacketTransport['send'];
  readonly writing: () => void;
  readonly wrote: () => void;
  readonly fail: (reason: Readonly<Error>, code?: number) => void;
}

export interface AuthenticationFlow {
  readonly method: string;
  start(): Promise<First>;
  connecting(): void;
  connected(): void;
  receive(packet: ReadonlyDeep<AuthReceive>): void;
  verify(packet: ReadonlyDeep<Connack>, accepted: () => void): void;
  hold?: (packet: ReadonlyDeep<Exclude<ReceivedPacket, { cmd: 'connack' | 'auth' | 'disconnect' }>>, deliver: () => void) => void;
  renew(options?: Readonly<ReauthenticateOptions>): Promise<void>;
  retire(error: Readonly<Error>): void;
}

type Create = (host: AuthHost) => AuthenticationFlow;
const providers = new WeakMap<object, Create>();

/** Keep the exchange implementation behind the optional durable-mqtt/auth import. */
export function bindAuthentication(create: Create): Authentication {
  const authentication = Object.freeze({ [brand]: true } as const);
  providers.set(authentication, create);
  return authentication;
}

export function authenticationProvider(value: unknown): Create | undefined {
  if (value === undefined) return undefined;
  const create = typeof value === 'object' && value !== null ? providers.get(value) : undefined;
  if (!create) throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Expected an MQTT authentication provider');
  return create;
}
