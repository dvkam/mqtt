import { MqttError } from './mqttError.js';
import {
  createReconnectingClient,
  type AttemptOptions,
  type Fields,
  type InlineOptions,
  type Reconnectable,
  type ReconnectingClient,
  type ReconnectOptions,
} from './reconnect.js';
import type { ClientFactory } from './session.js';
import type { SessionFile } from './sessionFile.js';
import { sessionBinding, type SessionState } from './sessionState.js';
import { ownOptions } from './util/ownOptions.js';

/** What `createDurableClient` asks of the factory options. It sets `sessionState` and `cleanStart` itself. */
export interface DurableClientOptions {
  /** The Client Identifier. It names the session at the broker, so it cannot be empty and must stay the same in every run. */
  clientId: string;
  /**
   * How many seconds the broker keeps the session while the client is away, an integer from 1 to 4,294,967,295. Set it to
   * more than the longest outage you expect. Defaults to 86,400, which is one day.
   */
  sessionExpiryInterval?: number;
  /** `createDurableClient` passes the file. */
  sessionState?: never;
  /** `createDurableClient` starts a new session only while the file holds none. */
  cleanStart?: never;
}

/** The options that every call of the factory gets from `createDurableClient`, also when the caller left them out. */
export interface DurableAttempt {
  /** The Client Identifier of the caller. */
  readonly clientId: string;
  /** True while the file holds no session, and after `resetSession()`. */
  readonly cleanStart: boolean;
  /** The interval of the caller, or 86,400. */
  readonly sessionExpiryInterval: number;
  /** The state in the file. */
  readonly sessionState: SessionState;
}

// Also widens the fields that the caller declared with a narrower type, so the factory must accept what it gets.
type WithAddedValues<Options> = {
  [Key in keyof Options]: Options[Key] | (Key extends keyof DurableAttempt ? DurableAttempt[Key] : never);
};

/** What the factory gets for each attempt. */
type DurableAttemptOptions<Options> = Fields<WithAddedValues<AttemptOptions<Options>> & DurableAttempt>;

/** The reconnect policy of `createDurableClient`, which always resumes the session. */
export interface DurableReconnectOptions<Bytes extends Uint8Array = Uint8Array> extends Omit<ReconnectOptions<Bytes>, 'resume'> {
  /** `createDurableClient` always resumes the session. */
  readonly resume?: never;
}

/**
 * Keep a connection to the broker and continue its session from `file` after a restart of the process. `file` comes from
 * `openSessionFile` or `openOutbox`. The function calls `createReconnectingClient` with the file as `sessionState`, with
 * `resume: true` and with a `sessionExpiryInterval` of one day unless you set another.
 *
 * While the file holds no session, the client sends Clean Start true. The broker then discards a session that it already
 * had for this Client Identifier, with the messages it queued. Call `createReconnectingClient` yourself when that session
 * needs protection.
 *
 * Disconnect the client before you close the file.
 *
 * @example
 * ```ts
 * const client = createDurableClient(createTcpClient, box, { host: 'localhost', clientId: 'meter-7' });
 * await box.add('meter/7', '21.5');
 * await client.disconnect();
 * ```
 */
export function createDurableClient<Options extends Reconnectable & InlineOptions, Bytes extends Uint8Array = Uint8Array>(
  create: (options: DurableAttemptOptions<Options>) => ClientFactory<Bytes> | Promise<ClientFactory<Bytes>>,
  file: Readonly<SessionFile>,
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The rule accepts `options: Options` alone. TypeScript infers `Options` from the factory, whose `sessionState` and `cleanStart` accept values, so a constraint that forbids both fails. The handlers in the test `durable` in test/types/public-client-types.ts would then lose the type of their message, and callers would have to annotate it.
  options: Options & Readonly<DurableClientOptions>,
  reconnect: Readonly<DurableReconnectOptions<Bytes>> = {},
): ReconnectingClient<Bytes> {
  if (sessionBinding(file)?.file === undefined)
    throw invalid('createDurableClient needs the file that openSessionFile or openOutbox returned');
  // A JavaScript caller could believe that these options had an effect.
  const own: readonly (readonly [string, unknown])[] = [
    ['sessionState', options.sessionState],
    ['cleanStart', options.cleanStart],
    ['resume', reconnect.resume],
  ];
  for (const [name, value] of own) if (value !== undefined) throw invalid('createDurableClient sets ' + name + ' itself');
  const { clientId, sessionExpiryInterval = 86_400, signal, onSessionEnd } = options;
  if (clientId === '') throw invalid('createDurableClient needs a clientId');
  return createReconnectingClient(
    // Each attempt reads the options again, so a getter can supply a fresh password.
    (attempt): ClientFactory<Bytes> | Promise<ClientFactory<Bytes>> => create({ ...ownOptions(options), ...attempt }),
    {
      clientId,
      sessionExpiryInterval,
      sessionState: file,
      cleanStart: file.clientId === undefined,
      ...(signal === undefined ? {} : { signal }),
      ...(onSessionEnd === undefined ? {} : { onSessionEnd }),
    },
    { ...ownOptions(reconnect), resume: true },
  );
}

function invalid(message: string): MqttError {
  return new MqttError('ERR_MQTT_INVALID_ARGUMENT', message);
}
