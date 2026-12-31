import { parallel, type DeliveryPolicy } from 'durable-mqtt/delivery';
import { enhancedAuthentication, type Authentication } from 'durable-mqtt/auth';
import { scram } from 'durable-mqtt/scram';
import {
  createBrowserClient,
  createReconnectingClient,
  isMqttError,
  subscribeMany,
  watchPageLifecycle,
  type ClientDiagnostic,
  type ClientSession,
  type PageReturn,
  type ReconnectEvent,
  type ReconnectOptions,
  type ReconnectStatus,
  type ReconnectingClient,
  type SessionEnd,
  type SubscribeOptions,
} from 'durable-mqtt/browser';
import { createTransportClient, type ReadonlyBytes } from 'durable-mqtt/portable';
import { createRequester, respond, type Requester } from 'durable-mqtt/request';
import { recovery, urlProblem } from './recovery.ts';
import { scriptedBroker } from './scripted.ts';

/** The connection target mode of the playground. */
export type PlaygroundMode = 'scripted' | 'broker';

/** Quality of Service levels supported by the playground. */
export type PlaygroundQos = 0 | 1 | 2;

/** When the broker sends retained messages for a SUBSCRIBE: always, only for a new subscription, or never. */
export type PlaygroundRetainHandling = 0 | 1 | 2;

/** Visual and semantic severity of a status or log entry. */
export type PlaygroundLogKind = 'info' | 'ok' | 'error';

/** High-level connection lifecycle state of the playground. */
export type PlaygroundConnectionState = 'idle' | 'waiting' | 'connected';

/** The four observable log streams in the playground. */
export type PlaygroundLogName = 'reconnects' | 'results' | 'messages' | 'diagnostics';

/** One entry recorded in a playground log stream. */
export interface PlaygroundLogEntry {
  readonly text: string;
  readonly kind: PlaygroundLogKind;
}

/** Current values of all form controls in the playground. */
export interface PlaygroundFields {
  readonly mode: PlaygroundMode;
  readonly url: string;
  readonly clientId: string;
  readonly username: string;
  readonly password: string;
  /** Logs in to the real broker with SCRAM-SHA-256, so the password stays in the page. */
  readonly scram: boolean;
  readonly willTopic: string;
  /** Seconds. 0 turns automatic pings off. */
  readonly keepAlive: number;
  /** How many QoS 1 and QoS 2 messages the broker may send before it waits for an acknowledgment. */
  readonly receiveMaximum: number;
  /** How many QoS 1 and QoS 2 deliveries can run at once. */
  readonly concurrency: number;
  readonly filter: string;
  readonly subscribeQos: PlaygroundQos;
  readonly noLocal: boolean;
  readonly retainAsPublished: boolean;
  readonly retainHandling: PlaygroundRetainHandling;
  /** Gives the subscription its own `onMessage` handler. */
  readonly ownHandler: boolean;
  readonly topic: string;
  readonly payload: string;
  readonly publishQos: PlaygroundQos;
  readonly retain: boolean;
  /** Your own name for a QoS 1 or QoS 2 message, which the reports about it repeat. Empty sends none. */
  readonly tag: string;
  /** Waits for a place when the publication limit is full, instead of failing with `ERR_MQTT_CAPACITY`. */
  readonly wait: boolean;
  /** How many copies one publish sends at once, from 1 to 1,000. */
  readonly copies: number;
  readonly drain: boolean;
  readonly sendWill: boolean;
}

/** Partial update applied to playground form fields. */
export type PlaygroundFieldPatch = Partial<PlaygroundFields>;

/** Availability state of interactive controls derived from the current connection state and mode. */
export interface PlaygroundControls {
  readonly urlDisabled: boolean;
  readonly connectDisabled: boolean;
  readonly subscribeDisabled: boolean;
  readonly publishDisabled: boolean;
  readonly disconnectDisabled: boolean;
  readonly dropDisabled: boolean;
  readonly retryNowDisabled: boolean;
  readonly clientStatusDisabled: boolean;
  readonly recoverHidden: boolean;
}

/** Active recovery offer presented after a validation or connection failure. */
export interface PlaygroundRecoveryOffer {
  readonly label: string;
}

/** Current status banner text and severity. */
export interface PlaygroundStatus {
  readonly text: string;
  readonly kind: PlaygroundLogKind;
}

/** All log streams, each ordered newest-first. */
export interface PlaygroundLogs {
  readonly reconnects: readonly PlaygroundLogEntry[];
  readonly results: readonly PlaygroundLogEntry[];
  readonly messages: readonly PlaygroundLogEntry[];
  readonly diagnostics: readonly PlaygroundLogEntry[];
}

/** Complete observable snapshot of the playground state. */
export interface PlaygroundState {
  readonly fields: PlaygroundFields;
  readonly connectionState: PlaygroundConnectionState;
  readonly status: PlaygroundStatus;
  readonly recovery: PlaygroundRecoveryOffer | undefined;
  readonly snapshot: ClientSession['connection'] | undefined;
  readonly urlInvalid: boolean;
  readonly controls: PlaygroundControls;
  readonly logs: PlaygroundLogs;
}

/** Optional overrides passed to `subscribe()`. */
export interface SubscribeInput {
  readonly filter?: string;
  readonly qos?: PlaygroundQos;
  readonly noLocal?: boolean;
  readonly retainAsPublished?: boolean;
  readonly retainHandling?: PlaygroundRetainHandling;
  readonly ownHandler?: boolean;
}

/** Result returned by `subscribe()`. */
export type SubscribeOutcome =
  | { readonly ok: true; readonly filter: string; readonly grantedQos: 0 | 1 | 2 }
  | { readonly ok: false; readonly filter: string; readonly error: string };

/** Result returned by `unsubscribe()`. */
export type UnsubscribeOutcome =
  | { readonly ok: true; readonly filter: string }
  | { readonly ok: false; readonly filter: string; readonly error: string };

/** Optional overrides passed to `publish()`. */
export interface PublishInput {
  readonly topic?: string;
  readonly payload?: string;
  readonly qos?: PlaygroundQos;
  readonly retain?: boolean;
  readonly tag?: string;
  readonly wait?: boolean;
  readonly copies?: number;
}

/** Result returned by `publish()`. */
export type PublishOutcome =
  | { readonly ok: true; readonly topic: string; readonly qos: PlaygroundQos }
  | { readonly ok: false; readonly topic: string; readonly error: string };

/** Result returned by `request()`. */
export type RequestOutcome = { readonly ok: true; readonly reply: string } | { readonly ok: false; readonly error: string };

/** Optional overrides passed to `disconnect()`. */
export interface DisconnectInput {
  readonly drain?: boolean;
  readonly sendWill?: boolean;
}

/** Result returned by `disconnect()`. */
export type DisconnectOutcome = { readonly ok: true } | { readonly ok: false; readonly error: string };

/** Configuration for `createPlayground()`. */
export interface PlaygroundOptions {
  /** Reads a persisted field value by key, or returns null when absent. */
  readonly readStored?: (key: string) => string | null;
  /** Persists a field value by key, or removes it when `value` is null. */
  readonly writeStored?: (key: string, value: string | null) => void;
  readonly securePage?: boolean;
  readonly initialDelayMs?: number;
  /** Called when URL validation fails with no automatic suggestion and the URL input should take focus. */
  readonly onFocusUrl?: () => void;
}

/**
 * Programmatic API exposing every human interaction in the MQTT playground. Both the DOM view and automated callers
 * drive the playground exclusively through this interface.
 */
export interface PlaygroundApi {
  getState(): PlaygroundState;
  onStateChange(listener: (state: PlaygroundState) => void): () => void;
  setFields(patch: Readonly<PlaygroundFieldPatch>): PlaygroundFields;
  setMode(mode: PlaygroundMode): void;
  setUrl(url: string): void;
  setClientId(clientId: string): void;
  setUsername(username: string): void;
  setPassword(password: string): void;
  setScram(scram: boolean): void;
  setWillTopic(willTopic: string): void;
  setKeepAlive(seconds: number): void;
  setReceiveMaximum(receiveMaximum: number): void;
  setConcurrency(concurrency: number): void;
  setFilter(filter: string): void;
  setSubscribeQos(qos: PlaygroundQos): void;
  setNoLocal(noLocal: boolean): void;
  setRetainAsPublished(retainAsPublished: boolean): void;
  setRetainHandling(retainHandling: PlaygroundRetainHandling): void;
  setOwnHandler(ownHandler: boolean): void;
  setTopic(topic: string): void;
  setPayload(payload: string): void;
  setPublishQos(qos: PlaygroundQos): void;
  setRetain(retain: boolean): void;
  setTag(tag: string): void;
  setWait(wait: boolean): void;
  setCopies(copies: number): void;
  setDrain(drain: boolean): void;
  setSendWill(sendWill: boolean): void;
  connect(): boolean;
  recover(): boolean;
  subscribe(options?: Readonly<SubscribeInput>): Promise<SubscribeOutcome>;
  /**
   * Subscribes to `filters`, or to the filters in the field separated by spaces, with one `subscribeMany()` call and the
   * options in the fields. When the call rejects, every outcome fails with its error. With a handler of its own each
   * filter has its own SUBSCRIBE, so the other filters can still be subscribed, and the log says so.
   */
  subscribeMany(filters?: readonly string[]): Promise<SubscribeOutcome[]>;
  /** Ends the subscription of `filter`, or of the filter in the field. */
  unsubscribe(filter?: string): Promise<UnsubscribeOutcome>;
  publish(options?: Readonly<PublishInput>): Promise<PublishOutcome>;
  /** Sends a request to `playground/echo`, which the page answers itself, and waits for the answer. */
  request(payload?: string): Promise<RequestOutcome>;
  disconnect(options?: Readonly<DisconnectInput>): Promise<DisconnectOutcome>;
  /** Exchange demonstration data with the scripted broker without reconnecting. */
  reauthenticate(): Promise<boolean>;
  drop(): boolean;
  retryNow(): boolean;
  /** Logs `status()` of the client and returns it. Undefined when the page has no client. */
  clientStatus(): ReconnectStatus | undefined;
}

const DEFAULT_FIELDS: PlaygroundFields = {
  mode: 'scripted',
  url: 'ws://127.0.0.1:18900',
  clientId: 'playground',
  username: '',
  password: '',
  scram: false,
  willTopic: '',
  keepAlive: 60,
  receiveMaximum: 16,
  concurrency: 1,
  filter: 'playground/#',
  subscribeQos: 0,
  noLocal: false,
  retainAsPublished: false,
  retainHandling: 0,
  ownHandler: false,
  topic: 'playground/hello',
  payload: 'Hello',
  publishQos: 0,
  retain: false,
  tag: '',
  wait: false,
  copies: 1,
  drain: true,
  sendWill: false,
};

type StoredFieldKey =
  | 'mode'
  | 'url'
  | 'clientId'
  | 'willTopic'
  | 'keepAlive'
  | 'receiveMaximum'
  | 'concurrency'
  | 'filter'
  | 'subscribeQos'
  | 'topic'
  | 'publishQos';

const STORAGE_KEYS: Readonly<Record<StoredFieldKey, string>> = {
  mode: 'playground.mode',
  url: 'playground.url',
  clientId: 'playground.client-id',
  willTopic: 'playground.will-topic',
  keepAlive: 'playground.keep-alive',
  receiveMaximum: 'playground.receive-maximum',
  concurrency: 'playground.concurrency',
  filter: 'playground.filter',
  subscribeQos: 'playground.subscribe-qos',
  topic: 'playground.topic',
  publishQos: 'playground.publish-qos',
};

function parseMode(value: string): PlaygroundMode {
  return value === 'broker' ? 'broker' : 'scripted';
}

function parseQos(value: string): PlaygroundQos {
  return value === '2' ? 2 : value === '1' ? 1 : 0;
}

function parseCount(value: string, fallback: number): number {
  return /^\d{1,5}$/u.test(value) ? Number(value) : fallback;
}

function storableUrl(value: string): boolean {
  if (!URL.canParse(value)) return false;
  const parsed = new URL(value);
  return (
    (parsed.protocol === 'ws:' || parsed.protocol === 'wss:') &&
    parsed.username === '' &&
    parsed.password === '' &&
    !value.includes('?') &&
    !value.includes('#')
  );
}

/** A rejection as the playground shows it: the stable code and whether the session ended, or the message for other errors. */
export function describeError(error: unknown): string {
  if (isMqttError(error)) {
    const reason = error.reasonCode === undefined ? '' : ` reason 0x${error.reasonCode.toString(16)}`;
    return `${error.code}${reason} fatal=${String(error.fatal)}: ${error.message}`;
  }
  return error instanceof Error ? `${error.name}: ${error.message}` : String(error);
}

/** Creates a headless, computer-driveable MQTT playground controller. */
export function createPlayground(options: Readonly<PlaygroundOptions> = {}): PlaygroundApi {
  const readFromStorage = options.readStored;
  const writeToStorage = options.writeStored;
  const securePage = options.securePage ?? false;
  const initialDelayMs = options.initialDelayMs ?? 5000;
  const onFocusUrl = options.onFocusUrl;

  const echoTopic = 'playground/echo';
  const repliesTopic = 'playground/replies/';
  // One requester for each client, and the session on which the page answers requests.
  let requester: Requester | undefined;
  let answering: ClientSession | undefined;

  const scripted = scriptedBroker();
  const decoder = new TextDecoder();
  const subscribed = new Map<string, SubscribeOptions>();
  const listeners = new Set<(state: PlaygroundState) => void>();

  const fields: {
    mode: PlaygroundMode;
    url: string;
    clientId: string;
    username: string;
    password: string;
    scram: boolean;
    willTopic: string;
    keepAlive: number;
    receiveMaximum: number;
    concurrency: number;
    filter: string;
    subscribeQos: PlaygroundQos;
    noLocal: boolean;
    retainAsPublished: boolean;
    retainHandling: PlaygroundRetainHandling;
    ownHandler: boolean;
    topic: string;
    payload: string;
    publishQos: PlaygroundQos;
    retain: boolean;
    tag: string;
    wait: boolean;
    copies: number;
    drain: boolean;
    sendWill: boolean;
  } = { ...DEFAULT_FIELDS };

  const readStored = (key: string): string | null => {
    if (readFromStorage === undefined) return null;
    try {
      return readFromStorage(key);
    } catch {
      // A browser that blocks storage throws here, and the playground then starts with its default values.
      return null;
    }
  };

  const persistField = (field: StoredFieldKey, value: string): void => {
    if (writeToStorage === undefined) return;
    const key = STORAGE_KEYS[field];
    try {
      writeToStorage(key, field === 'url' && !storableUrl(value) ? null : value);
    } catch {
      // A browser that blocks storage throws here, and the playground then keeps the value until it closes.
    }
  };

  const storedMode = readStored(STORAGE_KEYS.mode);
  if (storedMode !== null) fields.mode = parseMode(storedMode);
  const storedUrl = readStored(STORAGE_KEYS.url);
  if (storedUrl !== null) {
    if (storableUrl(storedUrl)) fields.url = storedUrl;
    else persistField('url', storedUrl);
  }
  const storedClientId = readStored(STORAGE_KEYS.clientId);
  if (storedClientId !== null) fields.clientId = storedClientId;
  const storedWillTopic = readStored(STORAGE_KEYS.willTopic);
  if (storedWillTopic !== null) fields.willTopic = storedWillTopic;
  const storedKeepAlive = readStored(STORAGE_KEYS.keepAlive);
  if (storedKeepAlive !== null) fields.keepAlive = parseCount(storedKeepAlive, DEFAULT_FIELDS.keepAlive);
  const storedConcurrency = readStored(STORAGE_KEYS.concurrency);
  if (storedConcurrency !== null) fields.concurrency = parseCount(storedConcurrency, DEFAULT_FIELDS.concurrency);
  const storedReceiveMaximum = readStored(STORAGE_KEYS.receiveMaximum);
  if (storedReceiveMaximum !== null) fields.receiveMaximum = parseCount(storedReceiveMaximum, DEFAULT_FIELDS.receiveMaximum);
  const storedFilter = readStored(STORAGE_KEYS.filter);
  if (storedFilter !== null) fields.filter = storedFilter;
  const storedSubscribeQos = readStored(STORAGE_KEYS.subscribeQos);
  if (storedSubscribeQos !== null) fields.subscribeQos = parseQos(storedSubscribeQos);
  const storedTopic = readStored(STORAGE_KEYS.topic);
  if (storedTopic !== null) fields.topic = storedTopic;
  const storedPublishQos = readStored(STORAGE_KEYS.publishQos);
  if (storedPublishQos !== null) fields.publishQos = parseQos(storedPublishQos);

  let client: ReconnectingClient | undefined;
  let session: ClientSession | undefined;
  let scriptedSession = false;
  let stopWatching: (() => void) | undefined;
  let connectionState: PlaygroundConnectionState = 'idle';
  let status: PlaygroundStatus = { text: 'Not connected.', kind: 'info' };
  let recoveryOffer: PlaygroundRecoveryOffer | undefined;
  let recoveryAction: (() => void) | undefined;
  let snapshot: ClientSession['connection'] | undefined;
  let urlInvalid = false;

  const logs: Record<PlaygroundLogName, PlaygroundLogEntry[]> = {
    reconnects: [],
    results: [],
    messages: [],
    diagnostics: [],
  };

  const getState = (): PlaygroundState => ({
    fields: { ...fields },
    connectionState,
    status: { ...status },
    recovery: recoveryOffer === undefined ? undefined : { ...recoveryOffer },
    snapshot,
    urlInvalid,
    controls: {
      urlDisabled: fields.mode === 'scripted',
      connectDisabled: connectionState !== 'idle',
      subscribeDisabled: connectionState !== 'connected',
      publishDisabled: connectionState !== 'connected',
      disconnectDisabled: connectionState === 'idle',
      dropDisabled: connectionState !== 'connected' || !scriptedSession,
      retryNowDisabled: connectionState === 'idle',
      clientStatusDisabled: connectionState === 'idle',
      recoverHidden: recoveryOffer === undefined,
    },
    logs: {
      reconnects: [...logs.reconnects],
      results: [...logs.results],
      messages: [...logs.messages],
      diagnostics: [...logs.diagnostics],
    },
  });

  let revision = 0;
  const emit = (): void => {
    const current = getState();
    const version = ++revision;
    for (const listener of listeners) {
      listener(current);
      // A listener can disconnect or change a field and send a newer snapshot to every listener.
      if (revision !== version) break;
    }
  };

  const appendLog = (list: PlaygroundLogName, text: string, kind: PlaygroundLogKind = 'info'): void => {
    logs[list].unshift({ text, kind });
    // Every state snapshot copies these lists, including on each incoming packet.
    if (logs[list].length > 200) logs[list].pop();
  };

  const offerRecovery = (label: string, action: () => void): void => {
    recoveryOffer = { label };
    recoveryAction = action;
  };

  const withdrawRecovery = (): void => {
    recoveryOffer = undefined;
    recoveryAction = undefined;
  };

  const onDiagnostic = (event: ClientDiagnostic): void => {
    if (event.kind === 'packet') appendLog('diagnostics', `${event.direction} ${event.command}`);
    else if (event.kind === 'connection') appendLog('diagnostics', `connection ${event.state}`);
    else appendLog('diagnostics', `${event.kind} a QoS ${String(event.qos)} message without a handler`);
    emit();
  };

  type ShownMessage = Readonly<{ topic: string; qos: PlaygroundQos; retain: boolean; payload: ReadonlyBytes }>;
  const showMessage = (message: ShownMessage, ownFilter?: string): void => {
    const flags = `QoS ${String(message.qos)}${message.retain ? ', retained' : ''}${ownFilter === undefined ? '' : `, handler of ${ownFilter}`}`;
    appendLog('messages', `${message.topic} [${flags}] ${decoder.decode(message.payload)}`);
    emit();
  };

  const previousEnd = (end: SessionEnd | undefined): string => {
    if (end === undefined) return 'none';
    if (end.kind === 'disconnect') return 'disconnect';
    const uncertain = (end.uncertain ?? []).map(
      ({ topic, messageId, tag, acknowledged }) =>
        `${topic} #${String(messageId)}${tag === undefined ? '' : ` tag ${tag}`}${acknowledged ? ' acknowledged' : ''}`,
    );
    return `${describeError(end.error)}; uncertain publications: ${uncertain.length === 0 ? 'none' : uncertain.join(', ')}`;
  };

  // A restore reads `subscribed` before each filter. Taking the entry out before the request keeps a restore from undoing
  // what the caller asked for in the meantime. A request that fails leaves the earlier subscription in place.
  const takeSubscribed = (key: string): (() => void) => {
    const owner = client;
    const earlier = subscribed.get(key);
    subscribed.delete(key);
    return () => {
      if (client === owner && earlier !== undefined && !subscribed.has(key)) subscribed.set(key, earlier);
    };
  };

  const subscribeAgain = async (): Promise<void> => {
    const current = session;
    if (current === undefined) return;
    for (const [again, options] of [...subscribed]) {
      if (session !== current) return;
      if (subscribed.get(again) !== options) continue;
      try {
        await current.subscribe(again, options);
        appendLog('results', `subscribed ${again} again after the reconnect`, 'ok');
      } catch (error) {
        appendLog('results', `subscribe ${again} again failed: ${describeError(error)}`, 'error');
      }
      emit();
    }
  };

  const onReturn = (event: PageReturn): void => {
    appendLog('reconnects', `page returned on ${event.trigger} after ${String(Math.round(event.awayMs))} ms: ${event.outcome}`);
    emit();
  };

  const retryNow = (): boolean => {
    if (client === undefined) return false;
    const retried = client.retryNow();
    appendLog('reconnects', `retryNow() returned ${String(retried)}`);
    emit();
    return retried;
  };

  const clientStatus = (): ReconnectStatus | undefined => {
    if (client === undefined) return undefined;
    const current = client.status();
    appendLog('reconnects', `status() returned ${JSON.stringify(current)}`);
    emit();
    return current;
  };

  const onReconnect = (event: ReconnectEvent): void => {
    switch (event.kind) {
      case 'connected':
        session = event.session;
        snapshot = event.session.connection;
        appendLog(
          'reconnects',
          `connected generation ${String(event.generation)} attempt ${String(event.attempt)}, previous end: ${previousEnd(event.previous)}`,
          'ok',
        );
        if (session.sessionState !== undefined)
          appendLog(
            'reconnects',
            `The client keeps this session in memory. The broker set an expiry of ${String(snapshot.sessionExpiryInterval)} seconds.`,
          );
        if (event.generation === 1) appendLog('results', `connected as ${event.session.connection.clientId}`, 'ok');
        status = { text: `Connected as ${event.session.connection.clientId}, session ${String(event.generation)}.`, kind: 'ok' };
        connectionState = 'connected';
        withdrawRecovery();
        emit();
        if (event.generation > 1) void subscribeAgain();
        break;
      case 'puback':
      case 'pubrec':
      case 'pubcomp':
        appendLog(
          'reconnects',
          `${event.kind.toUpperCase()} reason 0x${event.reasonCode.toString(16)} for ${event.topic} #${String(event.messageId)}${event.tag === undefined ? '' : ` tag ${event.tag}`}, sent again after the resume`,
          event.reasonCode < 0x80 ? 'ok' : 'error',
        );
        emit();
        break;
      case 'retrying': {
        session = undefined;
        snapshot = undefined;
        const hint = recovery(event.error, { scripted: scriptedSession, securePage, waiting: true });
        const delay = `attempt ${String(event.attempt)} in ${String(Math.round(event.delayMs))} ms`;
        appendLog('reconnects', `retrying ${delay} after ${describeError(event.error)}. ${hint}`, 'error');
        status = { text: `Waiting to reconnect after "${event.error.message}", ${delay}. ${hint}`, kind: 'error' };
        connectionState = 'waiting';
        offerRecovery('Retry now', () => {
          retryNow();
        });
        emit();
        break;
      }
      case 'stopped': {
        const hint =
          event.error === undefined ? '' : recovery(event.error, { scripted: scriptedSession, securePage, waiting: false });
        stopWatching?.();
        stopWatching = undefined;
        client = undefined;
        session = undefined;
        requester = undefined;
        answering = undefined;
        scriptedSession = false;
        subscribed.clear();
        snapshot = undefined;
        if (event.error === undefined) {
          appendLog('reconnects', `stopped: ${event.reason}`);
          status = { text: 'Not connected.', kind: 'info' };
        } else {
          appendLog('reconnects', `stopped: ${event.reason} ${describeError(event.error)}. ${hint}`, 'error');
          status = { text: `Stopped after "${event.error.message}". ${hint}`, kind: 'error' };
        }
        connectionState = 'idle';
        if (event.error === undefined) withdrawRecovery();
        else
          offerRecovery('Connect again', () => {
            connect();
          });
        emit();
        break;
      }
      default: {
        const unhandled: never = event;
        appendLog('reconnects', `unhandled reconnect event ${JSON.stringify(unhandled)}`, 'error');
        emit();
      }
    }
  };

  const connect = (): boolean => {
    if (connectionState !== 'idle') return false;
    scriptedSession = fields.mode === 'scripted';
    const problem = scriptedSession ? undefined : urlProblem(fields.url);
    if (problem !== undefined) {
      const { message, suggestion } = problem;
      urlInvalid = true;
      appendLog('results', `connect failed: ${message}`, 'error');
      status = { text: message, kind: 'error' };
      if (suggestion === undefined) {
        withdrawRecovery();
        emit();
        onFocusUrl?.();
      } else {
        offerRecovery(`Use ${suggestion.split('?')[0]}`, () => {
          setFields({ url: suggestion });
          connect();
        });
        emit();
      }
      return false;
    }
    const { username, password } = fields;
    const withScram = fields.scram && !scriptedSession;
    let delivery: DeliveryPolicy;
    let login: Authentication | undefined;
    try {
      delivery = parallel(fields.concurrency);
      if (withScram) login = scram({ username, password });
    } catch (error) {
      status = { text: describeError(error), kind: 'error' };
      appendLog('results', 'connect failed: ' + status.text, 'error');
      withdrawRecovery();
      emit();
      return false;
    }
    urlInvalid = false;
    status = { text: 'Connecting.', kind: 'info' };
    connectionState = 'waiting';
    withdrawRecovery();
    let sequence = 0;
    const shared = {
      ...(scriptedSession
        ? {
            authentication: enhancedAuthentication({
              method: 'playground-echo',
              start() {
                const value = ++sequence % 256;
                return {
                  initial: { authenticationData: Uint8Array.of(value) },
                  challenge() {
                    throw new Error('The scripted broker never sends a challenge.');
                  },
                  verify({ authenticationData }: Readonly<{ authenticationData?: ReadonlyBytes }>) {
                    if (authenticationData?.[0] !== value) throw new Error('The scripted broker returned another value.');
                  },
                };
              },
            }),
          }
        : {}),
      ...(login === undefined ? {} : { authentication: login }),
      clientId: fields.clientId,
      keepAlive: fields.keepAlive,
      receiveMaximum: fields.receiveMaximum,
      delivery,
      // Somebody watches the status line, so an unreachable address gets an answer before the default 30 seconds.
      connectTimeoutMs: 10_000,
      onDiagnostic,
      onMessage(message: ShownMessage) {
        showMessage(message);
      },
      onSessionEnd(event: SessionEnd) {
        if (event.kind === 'error') appendLog('results', `session ended: ${describeError(event.error)}`, 'error');
        else appendLog('results', 'session ended: disconnect');
        emit();
      },
      ...(username === '' ? {} : { username }),
      ...(password === '' || withScram ? {} : { password }),
      ...(fields.willTopic === '' ? {} : { will: { topic: fields.willTopic, payload: 'offline', retain: true } }),
    };
    const reconnect: ReconnectOptions = { initialDelayMs, onReconnect };
    const created = scriptedSession
      ? createReconnectingClient(createTransportClient.bind(undefined, scripted.transport), shared, reconnect)
      : createReconnectingClient(createBrowserClient, { ...shared, url: fields.url }, reconnect);
    client = created;
    stopWatching = watchPageLifecycle(created, { onReturn });
    emit();
    return true;
  };

  const recover = (): boolean => {
    const action = recoveryAction;
    if (action === undefined) return false;
    action();
    return true;
  };

  const setFields = (patch: Readonly<PlaygroundFieldPatch>): PlaygroundFields => {
    if (urlInvalid && (patch.mode !== undefined || patch.url !== undefined)) {
      urlInvalid = false;
      withdrawRecovery();
      status = { text: 'Not connected.', kind: 'info' };
    }
    if (patch.mode !== undefined) {
      fields.mode = patch.mode;
      persistField('mode', patch.mode);
    }
    if (patch.url !== undefined) {
      fields.url = patch.url;
      persistField('url', patch.url);
    }
    if (patch.clientId !== undefined) {
      fields.clientId = patch.clientId;
      persistField('clientId', patch.clientId);
    }
    if (patch.username !== undefined) fields.username = patch.username;
    if (patch.password !== undefined) fields.password = patch.password;
    if (patch.scram !== undefined) fields.scram = patch.scram;
    if (patch.willTopic !== undefined) {
      fields.willTopic = patch.willTopic;
      persistField('willTopic', patch.willTopic);
    }
    if (patch.keepAlive !== undefined) {
      fields.keepAlive = patch.keepAlive;
      persistField('keepAlive', String(patch.keepAlive));
    }
    if (patch.concurrency !== undefined) {
      fields.concurrency = patch.concurrency;
      persistField('concurrency', String(patch.concurrency));
    }
    if (patch.receiveMaximum !== undefined) {
      fields.receiveMaximum = patch.receiveMaximum;
      persistField('receiveMaximum', String(patch.receiveMaximum));
    }
    if (patch.filter !== undefined) {
      fields.filter = patch.filter;
      persistField('filter', patch.filter);
    }
    if (patch.subscribeQos !== undefined) {
      fields.subscribeQos = patch.subscribeQos;
      persistField('subscribeQos', String(patch.subscribeQos));
    }
    if (patch.topic !== undefined) {
      fields.topic = patch.topic;
      persistField('topic', patch.topic);
    }
    if (patch.payload !== undefined) fields.payload = patch.payload;
    if (patch.publishQos !== undefined) {
      fields.publishQos = patch.publishQos;
      persistField('publishQos', String(patch.publishQos));
    }
    if (patch.noLocal !== undefined) fields.noLocal = patch.noLocal;
    if (patch.retainAsPublished !== undefined) fields.retainAsPublished = patch.retainAsPublished;
    if (patch.retainHandling !== undefined) fields.retainHandling = patch.retainHandling;
    if (patch.ownHandler !== undefined) fields.ownHandler = patch.ownHandler;
    if (patch.retain !== undefined) fields.retain = patch.retain;
    if (patch.tag !== undefined) fields.tag = patch.tag;
    if (patch.wait !== undefined) fields.wait = patch.wait;
    if (patch.copies !== undefined) fields.copies = patch.copies;
    if (patch.drain !== undefined) fields.drain = patch.drain;
    if (patch.sendWill !== undefined) fields.sendWill = patch.sendWill;
    emit();
    return { ...fields };
  };

  return {
    getState,
    onStateChange(listener) {
      listeners.add(listener);
      return () => {
        listeners.delete(listener);
      };
    },
    setFields,
    setMode(mode) {
      setFields({ mode });
    },
    setUrl(url) {
      setFields({ url });
    },
    setClientId(clientId) {
      setFields({ clientId });
    },
    setUsername(username) {
      setFields({ username });
    },
    setPassword(password) {
      setFields({ password });
    },
    setScram(enabled) {
      setFields({ scram: enabled });
    },
    setWillTopic(willTopic) {
      setFields({ willTopic });
    },
    setKeepAlive(keepAlive) {
      setFields({ keepAlive });
    },
    setConcurrency(concurrency) {
      setFields({ concurrency });
    },
    setReceiveMaximum(receiveMaximum) {
      setFields({ receiveMaximum });
    },
    setNoLocal(noLocal) {
      setFields({ noLocal });
    },
    setRetainAsPublished(retainAsPublished) {
      setFields({ retainAsPublished });
    },
    setRetainHandling(retainHandling) {
      setFields({ retainHandling });
    },
    setOwnHandler(ownHandler) {
      setFields({ ownHandler });
    },
    setFilter(filter) {
      setFields({ filter });
    },
    setSubscribeQos(subscribeQos) {
      setFields({ subscribeQos });
    },
    setTopic(topic) {
      setFields({ topic });
    },
    setPayload(payload) {
      setFields({ payload });
    },
    setPublishQos(publishQos) {
      setFields({ publishQos });
    },
    setRetain(retain) {
      setFields({ retain });
    },
    setTag(tag) {
      setFields({ tag });
    },
    setWait(wait) {
      setFields({ wait });
    },
    setCopies(copies) {
      setFields({ copies });
    },
    setDrain(drain) {
      setFields({ drain });
    },
    setSendWill(sendWill) {
      setFields({ sendWill });
    },
    connect,
    recover,
    async subscribe(subscribeOptions) {
      if (subscribeOptions !== undefined)
        setFields({
          ...(subscribeOptions.filter === undefined ? {} : { filter: subscribeOptions.filter }),
          ...(subscribeOptions.qos === undefined ? {} : { subscribeQos: subscribeOptions.qos }),
          ...(subscribeOptions.noLocal === undefined ? {} : { noLocal: subscribeOptions.noLocal }),
          ...(subscribeOptions.retainAsPublished === undefined ? {} : { retainAsPublished: subscribeOptions.retainAsPublished }),
          ...(subscribeOptions.retainHandling === undefined ? {} : { retainHandling: subscribeOptions.retainHandling }),
          ...(subscribeOptions.ownHandler === undefined ? {} : { ownHandler: subscribeOptions.ownHandler }),
        });
      const currentFilter = fields.filter;
      const { subscribeQos: qos, noLocal, retainAsPublished, retainHandling, ownHandler } = fields;
      const options: SubscribeOptions = {
        qos,
        noLocal,
        retainAsPublished,
        retainHandling,
        ...(ownHandler
          ? {
              onMessage(message: ShownMessage) {
                showMessage(message, currentFilter);
              },
            }
          : {}),
      };
      const active = session;
      if (active === undefined) {
        appendLog('results', `subscribe ${currentFilter} failed: Not connected.`, 'error');
        emit();
        return { ok: false, filter: currentFilter, error: 'Not connected.' };
      }
      const putBack = takeSubscribed(currentFilter);
      try {
        const result = await active.subscribe(currentFilter, options);
        if (session === active) subscribed.set(currentFilter, options);
        appendLog('results', `subscribed ${currentFilter}: granted QoS ${String(result.grantedQos)}`, 'ok');
        emit();
        return { ok: true, filter: currentFilter, grantedQos: result.grantedQos };
      } catch (error) {
        putBack();
        const described = describeError(error);
        appendLog('results', `subscribe ${currentFilter} failed: ${described}`, 'error');
        emit();
        return { ok: false, filter: currentFilter, error: described };
      }
    },
    async subscribeMany(filters) {
      // A copy, so that a caller that changes its array afterwards does not change the filters that the results name.
      const list = filters === undefined ? fields.filter.split(' ').filter((each) => each !== '') : [...filters];
      const label = list.join(' ');
      const { subscribeQos: qos, noLocal, retainAsPublished, retainHandling, ownHandler } = fields;
      const options: SubscribeOptions = {
        qos,
        noLocal,
        retainAsPublished,
        retainHandling,
        ...(ownHandler
          ? {
              onMessage(message: ShownMessage) {
                showMessage(message, label);
              },
            }
          : {}),
      };
      const failAll = (error: string, note = ''): SubscribeOutcome[] => {
        appendLog('results', `subscribe ${label} failed: ${error}${note}`, 'error');
        emit();
        return list.map((filter) => ({ ok: false, filter, error }));
      };
      const active = session;
      if (active === undefined) return failAll('Not connected.');
      const putBack = list.map((filter) => takeSubscribed(filter));
      try {
        const outcomes = await subscribeMany(active, list, options);
        const shown = outcomes.map((outcome, index): SubscribeOutcome => {
          if ('error' in outcome) {
            putBack[index]?.();
            const described = describeError(outcome.error);
            appendLog('results', `subscribe ${outcome.topic} failed: ${described}`, 'error');
            return { ok: false, filter: outcome.topic, error: described };
          }
          if (session === active) subscribed.set(outcome.topic, options);
          appendLog('results', `subscribed ${outcome.topic}: granted QoS ${String(outcome.result.grantedQos)}`, 'ok');
          return { ok: true, filter: outcome.topic, grantedQos: outcome.result.grantedQos };
        });
        emit();
        return shown;
      } catch (error) {
        // The call can have subscribed some filters, but the page does not know which, so it restores none of them.
        for (const back of putBack) back();
        return failAll(
          describeError(error),
          ownHandler ? '. Each filter had its own SUBSCRIBE, so the other filters can be subscribed anyway.' : '',
        );
      }
    },
    async unsubscribe(filter) {
      if (filter !== undefined) setFields({ filter });
      const currentFilter = fields.filter;
      const active = session;
      if (active === undefined) {
        appendLog('results', `unsubscribe ${currentFilter} failed: Not connected.`, 'error');
        emit();
        return { ok: false, filter: currentFilter, error: 'Not connected.' };
      }
      const putBack = takeSubscribed(currentFilter);
      try {
        await active.unsubscribe(currentFilter);
        if (session === active) subscribed.delete(currentFilter);
        appendLog('results', `unsubscribed ${currentFilter}`, 'ok');
        emit();
        return { ok: true, filter: currentFilter };
      } catch (error) {
        putBack();
        const described = describeError(error);
        appendLog('results', `unsubscribe ${currentFilter} failed: ${described}`, 'error');
        emit();
        return { ok: false, filter: currentFilter, error: described };
      }
    },
    async publish(publishOptions) {
      if (publishOptions !== undefined)
        setFields({
          ...(publishOptions.topic === undefined ? {} : { topic: publishOptions.topic }),
          ...(publishOptions.payload === undefined ? {} : { payload: publishOptions.payload }),
          ...(publishOptions.qos === undefined ? {} : { publishQos: publishOptions.qos }),
          ...(publishOptions.retain === undefined ? {} : { retain: publishOptions.retain }),
          ...(publishOptions.tag === undefined ? {} : { tag: publishOptions.tag }),
          ...(publishOptions.wait === undefined ? {} : { wait: publishOptions.wait }),
          ...(publishOptions.copies === undefined ? {} : { copies: publishOptions.copies }),
        });
      const currentTopic = fields.topic;
      const currentPayload = fields.payload;
      const level = fields.publishQos;
      const { retain: currentRetain, tag, wait, copies } = fields;
      const active = session;
      if (active === undefined) {
        appendLog('results', `publish ${currentTopic} failed: Not connected.`, 'error');
        emit();
        return { ok: false, topic: currentTopic, error: 'Not connected.' };
      }
      if (!Number.isInteger(copies) || copies < 1 || copies > 1000) {
        const error = 'Enter a number of copies from 1 to 1000.';
        appendLog('results', `publish ${currentTopic} failed: ${error}`, 'error');
        emit();
        return { ok: false, topic: currentTopic, error };
      }
      const outcomes = await Promise.allSettled(
        Array.from({ length: copies }, async () =>
          active.publish(currentTopic, currentPayload, { qos: level, retain: currentRetain, wait, ...(tag === '' ? {} : { tag }) }),
        ),
      );
      const failures = new Map<string, number>();
      let sent = copies;
      let unmatched = 0;
      for (const outcome of outcomes) {
        if (outcome.status === 'fulfilled') {
          if (outcome.value?.reasonCode === 0x10) unmatched++;
          continue;
        }
        const described = describeError(outcome.reason);
        failures.set(described, (failures.get(described) ?? 0) + 1);
        sent--;
      }
      const part = (count: number): string => (copies === 1 ? '' : ` (${String(count)} of ${String(copies)} copies)`);
      if (sent > 0) {
        const answer = ['', ': PUBACK', ': PUBCOMP'][level] ?? '';
        const summary = `published ${currentTopic} at QoS ${String(level)}${answer}`;
        if (sent > unmatched) appendLog('results', summary + part(sent - unmatched), 'ok');
        if (unmatched > 0) {
          const code = level === 2 ? 'PUBREC 0x10' : '0x10';
          appendLog('results', `${summary} (${code}, No matching subscribers)${part(unmatched)}`, 'ok');
        }
      }
      for (const [described, count] of failures)
        appendLog('results', `publish ${currentTopic} failed${part(count)}: ${described}`, 'error');
      emit();
      const [firstFailure] = failures.keys();
      return firstFailure === undefined
        ? { ok: true, topic: currentTopic, qos: level }
        : { ok: false, topic: currentTopic, error: firstFailure };
    },
    async request(newPayload) {
      if (newPayload !== undefined) setFields({ payload: newPayload });
      const { payload } = fields;
      const owner = client;
      const active = session;
      if (owner === undefined || active === undefined) {
        appendLog('results', `request ${echoTopic} failed: Not connected.`, 'error');
        emit();
        return { ok: false, error: 'Not connected.' };
      }
      try {
        if (answering !== active) {
          await active.subscribe(echoTopic, {
            qos: 1,
            onMessage: respond(
              () => owner,
              (message) => ({ payload: 'Echo: ' + decoder.decode(message.payload), contentType: 'text/plain' }),
              {
                allow: (replyTo) => replyTo.startsWith(repliesTopic),
                onReplyError(error) {
                  appendLog('results', `reply failed: ${describeError(error)}`, 'error');
                  emit();
                },
              },
            ),
          });
          if (session === active) answering = active;
        }
        // The client identifier can hold a character that a topic name must not have.
        requester ??= createRequester(owner, { replyTopic: repliesTopic + encodeURIComponent(active.connection.clientId) });
        const reply = decoder.decode((await requester.request(echoTopic, payload)).payload);
        appendLog('results', `request ${echoTopic} answered: ${reply}`, 'ok');
        emit();
        return { ok: true, reply };
      } catch (error) {
        const described = describeError(error);
        appendLog('results', `request ${echoTopic} failed: ${described}`, 'error');
        emit();
        return { ok: false, error: described };
      }
    },
    async disconnect(disconnectOptions) {
      if (disconnectOptions !== undefined)
        setFields({
          ...(disconnectOptions.drain === undefined ? {} : { drain: disconnectOptions.drain }),
          ...(disconnectOptions.sendWill === undefined ? {} : { sendWill: disconnectOptions.sendWill }),
        });
      const currentDrain = fields.drain;
      const currentSendWill = fields.sendWill;
      const active = client;
      if (active === undefined) {
        appendLog('results', 'disconnect failed: Not connected.', 'error');
        emit();
        return { ok: false, error: 'Not connected.' };
      }
      try {
        await active.disconnect({ drain: currentDrain, reasonCode: currentSendWill ? 4 : 0 });
        appendLog('results', `disconnected${currentSendWill ? ' with the Will' : ''}`, 'ok');
        emit();
        return { ok: true };
      } catch (error) {
        const described = describeError(error);
        appendLog('results', `disconnect failed: ${described}`, 'error');
        emit();
        return { ok: false, error: described };
      }
    },
    async reauthenticate() {
      if (!scriptedSession || session === undefined) return false;
      try {
        await session.reauthenticate();
        appendLog('results', 'Verified a fresh value from the scripted broker.', 'ok');
        emit();
        return true;
      } catch (error) {
        appendLog('results', 'Re-authentication failed. ' + describeError(error), 'error');
        emit();
        return false;
      }
    },
    drop() {
      const dropped = scripted.drop();
      appendLog('results', dropped ? 'dropped the scripted connection' : 'no scripted connection to drop');
      emit();
      return dropped;
    },
    retryNow,
    clientStatus,
  };
}
