import {
  AuthenticationFailure,
  bindAuthentication,
  RetryableOpeningError,
  type Authentication,
  type AuthHost,
  type AuthenticationFlow,
} from './authBinding.js';
import { MqttError, endingFailure, transportFailure } from './mqttError.js';
import { ProtocolInputError } from './protocolInputError.js';
import { optionalUserProperties } from './publication.js';
import { resolveTimeout } from './timeout.js';
import { copyBinaryData, type ReadonlyDeep } from './util/bytes.js';
import { checkOptionNames, optionalOptions } from './util/knownOptions.js';
import { isAbortSignal } from './util/signal.js';
import { validateMqttString } from './util/validateTopic.js';
import { encodeAfterConnack, type UserProperty } from './wireCodec.js';

export type { Authentication, ReauthenticateOptions } from './authBinding.js';

/** What `start` receives for one exchange. */
export interface AuthenticationStart {
  /** `connect` for a new connection and `reauthenticate` for a renewal. */
  readonly phase: 'connect' | 'reauthenticate';
  /** The Client Identifier from the options at `connect`, and the one in effect at `reauthenticate`. */
  readonly clientId: string;
  /** Aborts when the exchange finished or the connection closed. Pass it to work that can still be running. */
  readonly signal: Readonly<AbortSignal>;
}

/** The fields that the provider sends to the broker. */
export interface AuthenticationReply {
  /** The Authentication Data. The method defines its content. */
  authenticationData?: Uint8Array;
  /** A text for the logs of the broker. CONNECT cannot carry one. */
  reasonString?: string;
  /** The User Properties, in wire order. */
  userProperties?: readonly UserProperty[];
}

/** The fields that the broker sent. */
export interface AuthenticationInput extends AuthenticationReply {
  /** An independent copy that the provider can write and pass directly to Web Crypto. */
  authenticationData?: Uint8Array<ArrayBuffer>;
  /** The method. It is always the one from CONNECT. */
  authenticationMethod: string;
}

/** The steps of one login or renewal. */
export interface AuthenticationExchange {
  /** The CONNECT or first AUTH fields. CONNECT has no Reason String. */
  initial?: AuthenticationReply;
  /** Answer a challenge of the broker. Throw or reject to end the connection. */
  challenge(this: void, packet: AuthenticationInput): AuthenticationReply | Promise<AuthenticationReply>;
  /** Check the broker's final proof. Throw or reject to end the connection. */
  verify(this: void, packet: AuthenticationInput): void | Promise<void>;
}

/** Your implementation of an authentication method. Pass it to `enhancedAuthentication`. */
export interface AuthenticationProvider {
  /** The name of the method as the broker knows it, for example `OAUTH2-JWT`. */
  method: string;
  /** Begin an exchange. The client calls it for each connection attempt and each renewal. */
  start(this: void, context: AuthenticationStart): AuthenticationExchange | Promise<AuthenticationExchange>;
}

function invalid(): MqttError {
  return new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Invalid MQTT authentication options');
}

// Never put arbitrary provider error text, keys or proof bytes into errors or diagnostics.
function authenticationError(fatal = true): MqttError {
  return new MqttError('ERR_MQTT_AUTHENTICATION', 'MQTT authentication failed', { fatal });
}

function isRecord(value: unknown): boolean {
  return typeof value === 'object' && value !== null;
}

type Captured = Omit<AuthenticationInput, 'authenticationMethod'>;

function capture(value: ReadonlyDeep<AuthenticationReply>, initialConnect = false): Captured {
  if (!isRecord(value)) throw authenticationError();
  const { authenticationData, reasonString, userProperties } = value;
  const reply: Captured = {};
  if (authenticationData !== undefined) {
    const data = copyBinaryData(authenticationData);
    if (typeof data === 'string') throw authenticationError();
    reply.authenticationData = data;
  }
  if (reasonString !== undefined) {
    if (initialConnect || typeof reasonString !== 'string' || !validateMqttString(reasonString)) throw authenticationError();
    reply.reasonString = reasonString;
  }
  if (userProperties !== undefined) reply.userProperties = optionalUserProperties(userProperties);
  return reply;
}

/** Make a reusable configuration. No credentials or exchange state are shared by the client across connections. */
export function enhancedAuthentication(provider: Readonly<AuthenticationProvider>): Authentication {
  if (!isRecord(provider)) throw invalid();
  const { method, start } = provider;
  if (typeof method !== 'string' || !validateMqttString(method) || typeof start !== 'function') throw invalid();
  return bindAuthentication((host) => createFlow(host, method, start));
}

interface Attempt {
  controller: AbortController;
  phase: 'starting' | 'waiting' | 'responding' | 'verifying' | 'verified';
  exchange?: Pick<AuthenticationExchange, 'challenge' | 'verify'>;
  writes: number;
  complete?: () => void;
  renewal?: PromiseWithResolvers<void>;
  cleanup?: () => void;
}

function attempt(): Attempt {
  return { controller: new AbortController(), phase: 'starting', writes: 0 };
}

function createFlow(host: AuthHost, method: string, start: AuthenticationProvider['start']): AuthenticationFlow {
  let current: Attempt | undefined = attempt();
  let clientId = host.clientId;
  let maximum: number | undefined;
  let ended: Error | undefined;
  const held: (() => void)[] = [];
  let heldBytes = 0;

  const protocol = (): void => {
    host.fail(new ProtocolInputError('Unexpected MQTT authentication packet', 0x82), 0x82);
  };
  const failed = (reason?: unknown): void => {
    const known = reason instanceof AuthenticationFailure;
    host.fail(known ? new MqttError('ERR_MQTT_AUTHENTICATION', reason.message) : authenticationError(), 0x83);
  };
  // The old identity is still active until the first AUTH starts the renewal on the wire.
  const rejectPreparation = (error: Readonly<MqttError>): void => {
    const active = current;
    if (!active?.renewal) return;
    current = undefined;
    active.cleanup?.();
    active.controller.abort();
    active.renewal.reject(error);
  };
  const finish = (): void => {
    const active = current;
    if (active?.phase !== 'verified' || active.writes !== 0) return;
    current = undefined;
    active.cleanup?.();
    active.complete?.();
    active.renewal?.resolve();
    // Keep interception in place during replay. A synchronous transport can append another packet underneath a handler.
    try {
      for (const deliver of held) {
        if (ended) break;
        deliver();
      }
    } catch (reason) {
      host.fail(endingFailure(transportFailure(reason, 'MQTT delivery failed')));
    }
    flow.hold = undefined;
    held.length = 0;
    heldBytes = 0;
    active.controller.abort();
  };
  const send = async (reasonCode: 0x18 | 0x19, fields: ReadonlyDeep<AuthenticationReply>): Promise<void> => {
    const active = current;
    if (!active) return;
    const packet = { cmd: 'auth', reasonCode, authenticationMethod: method, ...capture(fields) } as const;
    if (current !== active) return;
    if (maximum !== undefined && encodeAfterConnack(packet).byteLength > maximum) {
      const error = new MqttError('ERR_MQTT_CAPACITY', 'MQTT AUTH exceeds Maximum Packet Size', { fatal: reasonCode !== 0x19 });
      if (reasonCode === 0x19) rejectPreparation(error);
      else host.fail(error, 0x83);
      return;
    }
    // A peer can answer synchronously. An early success cannot hide a write failure.
    active.phase = 'waiting';
    active.writes++;
    try {
      host.writing();
      await host.send(packet);
      host.wrote();
    } catch (reason) {
      if (current === active) host.fail(endingFailure(transportFailure(reason, 'MQTT AUTH write failed')));
      return;
    }
    active.writes--;
    finish();
  };
  const prepare = async (phase: AuthenticationStart['phase']): Promise<Captured> => {
    const active = current;
    if (!active) throw authenticationError();
    let exchange: AuthenticationExchange;
    try {
      exchange = await start({ phase, clientId, signal: active.controller.signal });
    } catch {
      if (phase === 'connect') throw new RetryableOpeningError('ERR_MQTT_AUTHENTICATION', 'MQTT authentication failed');
      throw authenticationError(false);
    }
    if (current !== active) throw authenticationError();
    const { initial, challenge, verify } = exchange;
    if (typeof challenge !== 'function' || typeof verify !== 'function') throw authenticationError();
    active.exchange = { challenge, verify };
    return initial === undefined ? {} : capture(initial, phase === 'connect');
  };
  const answer = async (input: ReadonlyDeep<AuthenticationInput>): Promise<void> => {
    const active = current;
    const challenge = active?.exchange?.challenge;
    if (!active || !challenge) {
      protocol();
      return;
    }
    active.phase = 'responding';
    try {
      const fields = await challenge({ authenticationMethod: method, ...capture(input) });
      if (current === active) await send(0x18, fields);
    } catch (reason) {
      if (current === active) failed(reason);
    }
  };
  const verify = (packet: ReadonlyDeep<AuthenticationReply>): void => {
    const active = current;
    const check = active?.exchange?.verify;
    if (!active || !check || active.phase !== 'waiting') {
      protocol();
      return;
    }
    active.phase = 'verifying';
    const verified = (result: unknown): void => {
      if (current !== active) return;
      // A JavaScript verifier can return false for a bad proof. Only a void result accepts the broker.
      if (result !== undefined) {
        failed();
        return;
      }
      active.phase = 'verified';
      finish();
    };
    try {
      const result: unknown = check({ authenticationMethod: method, ...capture(packet) });
      if (result === undefined) verified(result);
      else
        void Promise.resolve(result)
          .then(verified)
          .catch((reason: unknown) => {
            if (current === active) failed(reason);
          });
    } catch (reason) {
      failed(reason);
    }
  };
  const flow: AuthenticationFlow = {
    method,
    async start() {
      const active = current;
      if (!active) throw authenticationError();
      try {
        const first = await prepare('connect');
        if (current !== active) throw authenticationError();
        return { authenticationMethod: method, ...first };
      } catch (error) {
        throw ended ?? (error instanceof RetryableOpeningError ? error : authenticationError());
      }
    },
    connecting() {
      if (!current) return;
      current.phase = 'waiting';
      current.writes++;
    },
    connected() {
      if (!current) return;
      current.writes--;
      finish();
    },
    receive(packet) {
      const active = current;
      if (active?.phase !== 'waiting' || packet.authenticationMethod !== method) {
        protocol();
        return;
      }
      if (packet.reasonCode === 0x18) void answer(packet);
      else if (active.renewal !== undefined) verify(packet);
      else protocol();
    },
    verify(packet, accepted) {
      const active = current;
      if (active?.phase !== 'waiting' || active.renewal || packet.authenticationMethod !== method) {
        protocol();
        return;
      }
      maximum = packet.maximumPacketSize;
      clientId = packet.assignedClientIdentifier ?? clientId;
      active.complete = accepted;
      flow.hold = (input, deliver) => {
        // Framed PUBLISH payloads retain the complete allocation, including properties. Other control packets have
        // no payload and the encoder can measure them while the proof is pending.
        // Charge for the packet and replay closure even on tiny frames. Receive Maximum does not cover QoS 0.
        const overhead = 256;
        const bytes = overhead + (input.cmd === 'publish' ? input.payload.buffer.byteLength : encodeAfterConnack(input).length);
        if (heldBytes + bytes > Math.max(4 * 1024 * 1024, host.maxPacketBytes + overhead)) {
          host.fail(new RetryableOpeningError('ERR_MQTT_CAPACITY', 'Too much MQTT input during authentication'), 0x83);
          return;
        }
        heldBytes += bytes;
        held.push(deliver);
      };
      verify(packet);
    },
    async renew(options) {
      const { signal, timeoutMs = host.timeoutMs, ...rest } = optionalOptions(options, 'reauthenticate');
      checkOptionNames(rest, 'reauthenticate');
      if (signal !== undefined && !isAbortSignal(signal)) throw invalid();
      const timeout = resolveTimeout(timeoutMs);
      if (ended) throw ended;
      if (current) throw new MqttError('ERR_MQTT_SESSION_IN_USE', 'MQTT re-authentication already in progress', { fatal: false });
      const active = attempt();
      const renewal = Promise.withResolvers<void>();
      active.renewal = renewal;
      current = active;
      const cancel = (timedOut: boolean): void => {
        if (current !== active) return;
        const error = new MqttError(timedOut ? 'ERR_MQTT_TIMEOUT' : 'ERR_MQTT_ABORTED', 'MQTT re-authentication interrupted', {
          fatal: active.phase !== 'starting',
        });
        if (active.phase !== 'starting') {
          host.fail(error, 0x83);
          return;
        }
        rejectPreparation(error);
      };
      const abort = (): void => {
        cancel(false);
      };
      const timer = setTimeout(() => {
        cancel(true);
      }, timeout);
      active.cleanup = () => {
        clearTimeout(timer);
        signal?.removeEventListener('abort', abort);
      };
      if (signal?.aborted === true) abort();
      else {
        signal?.addEventListener('abort', abort, { once: true });
        void prepare('reauthenticate')
          .then(async (fields: ReadonlyDeep<AuthenticationReply>) => {
            if (current === active) await send(0x19, fields);
          })
          .catch(() => {
            if (current === active) rejectPreparation(authenticationError(false));
          });
      }
      return renewal.promise;
    },
    retire(error) {
      ended = error;
      const active = current;
      current = undefined;
      flow.hold = undefined;
      held.length = 0;
      active?.cleanup?.();
      active?.renewal?.reject(error);
      active?.controller.abort();
    },
  };
  return flow;
}
