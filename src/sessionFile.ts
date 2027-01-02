import type { BoxDriver, BoxSender, SenderJournal } from './outboxProtocol.js';
import { resolve } from 'node:path';
import { Worker } from 'node:worker_threads';
import { MqttError } from './mqttError.js';
import { nodeBytes } from './nodeMessage.js';
import { capturePublication } from './publication.js';
import {
  bindSessionState,
  registerSessionBinding,
  sessionStateOf,
  type SessionBinding,
  type SessionEvents,
  type SessionFileSubscription,
  type SessionState,
  type SessionLease,
} from './sessionState.js';
import type { MessageHandler } from './session.js';
import { StoredRoutes, type FilterTarget } from './storedRoutes.js';
import { routeTarget } from './subscriptionRoutes.js';
import type { Batch, Change, Reply, Snapshot } from './sessionFileWorker.js';
import type { ReadonlyDeep } from './util/bytes.js';
import { checkOptionNames, optionalOptions } from './util/knownOptions.js';
import { validateMqttString, validateTopic, validateTopicName } from './util/validateTopic.js';
import { encodePacket, PacketDecoder } from './wireCodec.js';

function fileError(path: string, cause: unknown, busy = false): MqttError {
  const reason = cause instanceof Error ? cause.message : String(cause);
  return new MqttError(
    busy ? 'ERR_MQTT_SESSION_IN_USE' : 'ERR_MQTT_SESSION_STORE',
    'MQTT session file ' + path + (busy ? ' is in use: ' : ': ') + reason,
    { cause },
  );
}

/** A session state held in a local SQLite file. Close it after disconnecting the client. */
export interface SessionFile extends SessionState, AsyncDisposable {
  /** True when this open created the database. */
  readonly created: boolean;
  /** At open, the Client Identifier of a first CONNECT without an accepted CONNACK. */
  readonly firstConnectPending: string | undefined;
  /**
   * Wait for pending commits and release the file. Rejects while a client uses it. After `disconnect()` or an abort during
   * a connection attempt, it waits until that attempt no longer uses the file. Once closing starts, every call returns
   * the same promise.
   */
  close(): Promise<void>;
}

/** The handler of a subscription that an earlier process made. */
export interface SessionFileHandler {
  /** The topic filter exactly as in its `subscribe()` call, with any `$share/` prefix. */
  readonly topic: string;
  /** Receives the messages of the subscription. `payload` and `correlationData` are Buffers. */
  readonly onMessage: MessageHandler<Buffer>;
}

/** The handlers for the subscriptions that a session file can hold. */
export interface SessionFileOptions {
  /**
   * The handlers of the subscriptions in the stored session. The broker can deliver to them as soon as it accepted the
   * connection, before any `subscribe()` call. Name every filter that has a handler of its own. Without this option, a
   * reconnecting client that resumes the session first takes them from its `subscriptions`. The client ignores them while
   * the file holds no session.
   */
  readonly handlers?: readonly SessionFileHandler[];
}

/** Open one file for one broker, tenant and Client Identifier. The worker keeps Node running until close. */
export async function openSessionFile(path: string, options?: Readonly<SessionFileOptions>): Promise<SessionFile> {
  const { handlers, ...rest } = optionalOptions(options, 'session file');
  checkOptionNames(rest, 'session file');
  const store = await openSessionStore(path, handlers === undefined ? {} : { handlers });
  return store.binding.state;
}

function invalid(message: string): MqttError {
  return new MqttError('ERR_MQTT_INVALID_ARGUMENT', message);
}

function isHandler(value: unknown): value is MessageHandler<Buffer> {
  return typeof value === 'function';
}

/** The checked handlers, each with its filter. */
function captureHandlers({ handlers }: Readonly<SessionFileOptions>): readonly FilterTarget[] | undefined {
  if (handlers === undefined) return undefined;
  const targets = new Map<FilterTarget[0], FilterTarget[1]>();
  const list: unknown = handlers;
  if (!Array.isArray(list)) throw invalid('MQTT session file handlers must be an array');
  for (const entry of handlers) {
    const given: unknown = entry;
    if (typeof given !== 'object' || given === null) throw invalid('An MQTT session file handler must be an object');
    const { topic, onMessage, ...rest } = entry;
    checkOptionNames(rest, 'session file handler');
    if (!validateTopic(topic)) throw invalid('Invalid topic filter in the MQTT session file handlers');
    if (!isHandler(onMessage)) throw invalid('MQTT onMessage must be a function');
    if (targets.has(topic)) throw invalid('The MQTT session file handlers name a topic filter twice');
    targets.set(topic, routeTarget(onMessage, nodeBytes));
  }
  return [...targets];
}

export interface SessionFileStore {
  readonly binding: SessionBinding & { readonly state: SessionFile };
  readonly created: boolean;
  /** A CONNECT attempt is not evidence that the broker created a session for this file. */
  readonly firstConnectPending: string | undefined;
  readonly beginFirstConnect: (clientId: string) => Promise<void>;
  readonly batches: () => number;
  readonly idle: () => Promise<void>;
  readonly fail: (error: Readonly<Error>) => void;
  /** Stop after the last requested commit. A caller must release the lease first to save any later changes. */
  readonly shutdown: () => Promise<void>;
}

const maximumPacketSize = 268435460;

function restore(
  path: string,
  routes: Pick<StoredRoutes, keyof StoredRoutes>,
  handlers: readonly FilterTarget[] | undefined,
  { client, qos, pending, exchanges, delivered }: ReadonlyDeep<Snapshot>,
  events: Readonly<SessionEvents>,
): SessionBinding {
  const memory = bindSessionState(events, routes);
  if (client === null) return memory;
  if (!validateMqttString(client)) throw fileError(path, 'Invalid Client Identifier');
  const lease = memory.claim(client);
  if (lease instanceof MqttError) throw lease;
  // Replay into a new state. The real CONNACK on the next connection checks its limits against these publications.
  lease.resume({
    clientId: client,
    sessionPresent: false,
    sessionExpiryInterval: 0,
    receiveMaximum: 65535,
    maximumQos: 2,
    retainAvailable: true,
    keepAlive: 0,
    serverKeepAlive: 0,
    topicAliasMaximum: 0,
    wildcardSubscriptionAvailable: true,
    subscriptionIdentifiersAvailable: true,
    sharedSubscriptionAvailable: true,
  });
  routes.adopt(handlers);
  lease.setCleanStartPending(pending);
  // No SUBACK from the old process can lower its last unanswered request.
  lease.granted(qos, true);
  for (const { id, topic, tag, packet, link } of exchanges) {
    if (!validateTopicName(topic)) throw fileError(path, 'Invalid stored topic');
    if (packet === null) {
      lease.record(capturePublication(topic, '', { tag: tag ?? undefined }, true, 0, maximumPacketSize, 2), id);
      lease.received(id, 0, false);
      continue;
    }
    const decoder = new PacketDecoder({ maxPacketBytes: maximumPacketSize });
    const packets = decoder.push(packet);
    decoder.finish();
    const [publish] = packets;
    if (
      packets.length !== 1 ||
      publish?.cmd !== 'publish' ||
      publish.topic !== topic ||
      (publish.qos !== 1 && publish.qos !== 2) ||
      publish.messageId !== id ||
      publish.dup === true
    )
      throw fileError(path, 'Invalid stored PUBLISH');
    const options = { ...publish, tag: tag ?? undefined };
    const publication = capturePublication(
      topic,
      publish.payload,
      options,
      true,
      maximumPacketSize,
      maximumPacketSize,
      publish.qos,
    );
    lease.record(link ? { ...publication, outbox: link } : publication, id);
  }
  for (const id of delivered) lease.inbound.delivered(id, lease.inbound.begin(id));
  void lease.release();
  return memory;
}

interface Journal {
  readonly note: (change: ReadonlyDeep<Change | { kind: 'pending'; pending: boolean } | { kind: 'subscription' }>) => void;
  readonly commit: NonNullable<SessionLease['commit']>;
  /** Clear the stored session and commit it at once. `close()` reports a failure of that commit. */
  readonly reset: () => void;
  readonly unavailable: (clientId: string) => MqttError | undefined;
}

/** The reconnecting client that uses the file. */
interface Attachment {
  readonly attach: (events: Readonly<SessionEvents>, subscriptions: readonly SessionFileSubscription[]) => void;
  readonly detach: () => void;
  /** Whether a reconnecting client other than `client` uses the file. */
  readonly attached: (client: Readonly<SessionEvents> | undefined) => boolean;
  readonly fallbackQos: SessionBinding['fallbackQos'];
  /** The broker resumed the session. The client reads the messages behind the CONNACK after this call. */
  readonly resumed: () => void;
}

function bind(
  memory: SessionBinding,
  { note, reset, commit, unavailable }: Journal,
  state: Readonly<SessionFile>,
  beginFirstConnect: SessionFileStore['beginFirstConnect'],
  { attach, detach, attached, fallbackQos, resumed }: Readonly<Attachment>,
  driver?: BoxDriver,
): Pick<SessionFileStore, 'binding'> & {
  inUse: () => boolean;
  isEnding: () => boolean;
  released: () => Promise<void>;
} {
  let current: SessionLease | undefined;
  // Set while a canceled attempt still holds the lease.
  let ending: PromiseWithResolvers<void> | undefined;
  const vacate = (): void => {
    current = undefined;
    ending?.resolve();
    ending = undefined;
    sender?.release();
    sender = undefined;
  };
  let sender: BoxSender | undefined;
  // Each reconnecting client gets a binding of its own, because the file has to tell its attempts from other clients.
  const bindingFor = (client: Readonly<SessionEvents> | undefined): SessionBinding => ({
    ...memory,
    state:
      client === undefined
        ? state
        : sessionStateOf(
            () => state.inFlight,
            () => state.clientId,
          ),
    file: {
      attach(events, subscriptions) {
        attach(events, subscriptions);
        const own = bindingFor(events);
        registerSessionBinding(own);
        return own;
      },
    },
    detach,
    ready(actual) {
      if (client && !attached(client) && actual === state) sender?.ready();
    },
    fallbackQos,
    drop(clientId) {
      // The next attempt would refuse another Client Identifier too, but only after the owner lost what it has to continue.
      if (clientId !== undefined) {
        if (clientId === '') throw invalid('resetSession() with an MQTT session file or outbox needs a clientId in the options');
        const owner = memory.state.clientId;
        const error = unavailable(clientId);
        if (error) throw error;
        if (owner !== undefined && owner !== clientId)
          throw invalid('A reset needs the clientId whose session the MQTT session file holds');
      }
      vacate();
      reset();
      return memory.drop();
    },
    claim(clientId, cleanStart) {
      if (clientId === '') return invalid('MQTT sessionState needs a clientId');
      // Between two attempts nothing holds the lease, but the file still belongs to that client and its handlers.
      if (attached(client)) return invalid('MQTT session file is in use by a reconnecting client');
      const lease = unavailable(clientId) ?? memory.claim(clientId, cleanStart);
      if (lease instanceof MqttError) return lease;
      current = lease;
      const forget: SenderJournal['forget'] = (id, reason, skipped) => {
        if (current !== lease) return;
        const publication = lease.recorded(id);
        if (!publication) return;
        const link = publication.outbox;
        // A temporary refusal cannot remove just one link from a committed group. Keep the whole
        // group for recovery if the ordered sender did not establish a terminal decision.
        if (link && !reason) {
          sender?.fail(new MqttError('ERR_MQTT_SESSION_CONFLICT', 'Unresolved outbox withdrawal'));
          return;
        }
        lease.forget(id);
        if (skipped !== true)
          note(link && reason ? { kind: 'withdraw', id, sequence: link.sequence, reason } : { kind: 'remove', id });
      };
      sender = driver?.claim({ recorded: lease.recorded, forget, commit }, client !== undefined);
      const { inbound } = lease;
      let prepared = false;
      return {
        ...lease,
        sender,
        state,
        commit,
        async beforeConnect() {
          if (!memory.holdsSession()) {
            await beginFirstConnect(clientId);
            return;
          }
          if (cleanStart === true) {
            // A crash from here on can lose the answer. Only the transport knows when it actually starts the write.
            prepared = true;
            note({ kind: 'pending', pending: true });
          }
          await commit();
        },
        setCleanStartPending(pending) {
          if (current !== lease) return;
          prepared = false;
          lease.setCleanStartPending(pending);
          if (memory.holdsSession()) note({ kind: 'pending', pending: pending || memory.requiresCleanStart() });
        },
        resume(connection) {
          const result = lease.resume(connection);
          if (result instanceof MqttError) return result;
          if (connection.sessionPresent) {
            resumed();
            for (const [id, publication] of result)
              if (publication.outbox) note({ kind: 'resume', id, sequence: publication.outbox.sequence });
          } else note({ kind: 'clear' });
          return result;
        },
        record(publication, id) {
          if (current !== lease) return;
          lease.record(publication, id);
          if (publication.outbox) {
            note({ kind: 'link', id, sequence: publication.outbox.sequence });
            return;
          }
          const { topic, tag, payload, qos = 1, retain, properties } = publication;
          // Only the encoder's new buffer may be transferred. The application and the resend map both keep their bytes.
          const packet = encodePacket({ cmd: 'publish', topic, payload, qos, retain, dup: false, messageId: id, ...properties });
          note({ kind: 'publish', id, topic, tag: tag ?? null, packet: packet.buffer });
        },
        received(id, code, resent) {
          if (current !== lease) return;
          lease.received(id, code, resent);
          note({ kind: code < 128 ? 'release' : 'remove', id });
        },
        settle(id, code, resent) {
          if (current !== lease) return;
          const link = lease.recorded(id)?.outbox;
          if (link && sender?.acknowledge(id, resent) !== true) return;
          lease.settle(id, code, resent);
          note(link ? { kind: 'settle', id, code, sequence: link.sequence } : { kind: 'remove', id });
          // An ACK can arrive inside write(), before a native failure or a long idle period.
          if (link) void commit()?.catch(() => {});
        },
        forget,
        completed(id, code, resent) {
          if (current !== lease) return;
          lease.completed(id, code, resent);
          note({ kind: 'released', id });
        },
        inbound: {
          ...inbound,
          delivered(id, token) {
            const handling = inbound.phase(id) === 'handling';
            inbound.delivered(id, token);
            if (!handling || inbound.phase(id) !== 'delivered') return;
            note({ kind: 'delivered', id });
            // The handler outlived its connection, so no PUBREC asks for the commit. close() reports a failure.
            if (current !== lease) void commit()?.catch(() => {});
          },
          release(id) {
            const result = inbound.release(id);
            if (result === 'released') note({ kind: 'complete', id });
            return result;
          },
        },
        requested(qos, handled) {
          lease.requested(qos, handled);
          if (qos !== 0) note({ kind: 'subscription' });
        },
        answered(qos, handled) {
          lease.answered(qos, handled);
          if (qos !== 0) note({ kind: 'subscription' });
        },
        granted(qos, handled) {
          lease.granted(qos, handled);
          if (qos !== 0) note({ kind: 'subscription' });
        },
        ending() {
          if (current === lease) ending ??= Promise.withResolvers();
        },
        release(): Promise<void> | undefined {
          if (current === lease) {
            vacate();
            // A timeout or local refusal before the write leaves any earlier unanswered Clean Start in effect.
            if (prepared) note({ kind: 'pending', pending: memory.requiresCleanStart() });
          }
          void lease.release();
          return commit();
        },
      };
    },
  });
  const binding = { ...bindingFor(undefined), state };
  registerSessionBinding(binding);
  return {
    binding,
    inUse: () => current !== undefined,
    isEnding: () => ending !== undefined,
    released: async () => ending?.promise,
  };
}

function workerArguments(): string[] {
  // A file worker cannot use --input-type. Keep only the permission model and its filesystem grants.
  if (!Object.hasOwn(process, 'permission')) return [];
  const args = ['--permission'];
  for (const [index, flag] of process.execArgv.entries()) {
    if (/^--allow-fs-(read|write)=/u.test(flag)) args.push(flag);
    else if (flag === '--allow-fs-read' || flag === '--allow-fs-write') {
      const path = process.execArgv[index + 1];
      if (path !== undefined) args.push(flag, path);
    }
  }
  return args;
}

export async function openSessionStore(path: string, given: Readonly<SessionFileOptions> = {}): Promise<SessionFileStore> {
  return openFile(path, given, {});
}

export async function openFile<Methods extends object>(
  path: string,
  given: Readonly<SessionFileOptions>,
  methods: Methods,
  driver?: BoxDriver,
): Promise<SessionFileStore & { readonly state: SessionFile & Methods }> {
  if (typeof path !== 'string' || path === '' || path.includes('\0'))
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Expected a non-empty MQTT session file path without NUL');
  const handlers = captureHandlers(given);
  const routes = new StoredRoutes();
  const options = { workerData: driver ? { outbox: resolve(path) } : resolve(path), execArgv: workerArguments() };
  let worker: Worker;
  try {
    worker = import.meta.url.endsWith('.ts')
      ? new Worker(new URL('./sessionFileWorker.ts', import.meta.url), options)
      : new Worker(new URL('./sessionFileWorker.js', import.meta.url), options);
  } catch (error) {
    throw fileError(path, error);
  }
  let ready: PromiseWithResolvers<ReadonlyDeep<Snapshot>> | undefined = Promise.withResolvers<ReadonlyDeep<Snapshot>>();
  const exited = Promise.withResolvers<void>();
  let failure: Readonly<Error> | undefined;
  let closing = false;
  let closed: Promise<void> | undefined;
  // Whether the changes, the running batch or a failed one hold a delivery to a QoS 2 handler. The connection can end
  // before it sees the failure, so close() reports it.
  let newDelivery = false;
  let savingDelivery = false;
  let lostDelivery = false;
  // The application takes the publications that a reset drops. After a restart the file must not report them again.
  let savedReset: Promise<void> | undefined;
  let batches = 0;
  let changes: Change[] = [];
  let pending = false;
  let dirty = false;
  let running: PromiseWithResolvers<void> | undefined;
  let waiting: PromiseWithResolvers<void> | undefined;
  const fail = (error: Readonly<Error>): void => {
    if (failure) return;
    failure = error;
    driver?.fail(error);
    lostDelivery = newDelivery || savingDelivery;
    ready?.reject(error);
    running?.reject(error);
    waiting?.reject(error);
    running = waiting = undefined;
    changes = [];
    worker.postMessage(null);
  };
  const start = (): void => {
    if (running || !waiting) return;
    running = waiting;
    waiting = undefined;
    const batch: Batch = { client: memory.state.clientId ?? null, first, qos: memory.deliveryQos(), pending, changes };
    const transfer: ArrayBuffer[] = [];
    for (const change of changes) if (change.kind === 'publish') transfer.push(change.packet);
    changes = [];
    savingDelivery = newDelivery;
    newDelivery = false;
    dirty = false;
    batches++;
    try {
      worker.postMessage(batch, transfer);
    } catch (error) {
      fail(fileError(path, error));
    }
  };
  worker.on('message', (reply: ReadonlyDeep<Reply>) => {
    if (reply === 'committed' || 'committed' in reply) {
      if (reply !== 'committed') driver?.committed(reply);
      savingDelivery = false;
      running?.resolve();
      running = undefined;
      start();
    } else if ('error' in reply) fail(fileError(path, reply.error, reply.busy));
    else if ('outbox' in reply) driver?.reply(reply);
    else ready?.resolve(reply);
  });
  worker.on('error', (error) => {
    fail(fileError(path, error));
  });
  worker.on('exit', (code) => {
    if (!closing || running || waiting || driver?.busy() === true) fail(fileError(path, 'Unexpected worker exit ' + String(code)));
    exited.resolve();
  });
  const shutdown = async (): Promise<void> => {
    closing = true;
    if (!failure) {
      await (waiting ?? running)?.promise.catch(() => {});
      worker.postMessage(null);
    }
    await exited.promise;
  };
  const snapshot = await ready.promise.catch(async (error: unknown) => {
    await exited.promise;
    throw error;
  });
  ready = undefined;
  let first = snapshot.first;
  let observer: Readonly<SessionEvents> | undefined;
  // The handlers of the reconnecting client that uses the file.
  let offered: readonly FilterTarget[] = [];
  let memory: SessionBinding;
  try {
    if (first !== null && (first === '' || !validateMqttString(first))) throw fileError(path, 'Invalid first CONNECT identifier');
    memory = restore(path, routes, handlers, snapshot, {
      dropped(publications) {
        observer?.dropped(publications);
      },
      resent(kind, publication, messageId, reasonCode) {
        observer?.resent(kind, publication, messageId, reasonCode);
      },
    });
  } catch (error) {
    await shutdown();
    if (error instanceof MqttError && error.code === 'ERR_MQTT_SESSION_STORE') throw error;
    throw fileError(path, error);
  }
  pending = snapshot.pending;
  const closedFile = (): MqttError => new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT session file is closed: ' + path);
  let preserved: string | undefined;
  const journal: Journal = {
    unavailable(clientId) {
      if (closed) return closedFile();
      const owner = preserved ?? driver?.guard();
      if (owner !== undefined && owner !== clientId)
        return invalid('MQTT outbox has outstanding work for another Client Identifier');
      if (failure) return failure instanceof MqttError ? failure : fileError(path, failure);
      if (first !== null && first !== clientId)
        return new MqttError(
          'ERR_MQTT_INVALID_ARGUMENT',
          'MQTT session file ' + path + ' has an unanswered CONNECT with another Client Identifier',
        );
      return undefined;
    },
    note(change) {
      dirty = true;
      if (change.kind === 'delivered') {
        newDelivery = true;
        lostDelivery = failure !== undefined;
      }
      if (failure || closing) return;
      if (change.kind === 'pending') pending = change.pending;
      else if (change.kind !== 'subscription') {
        if (change.kind === 'clear') {
          pending = false;
          first = null;
        }
        changes.push(change);
      }
    },
    reset() {
      if (driver) preserved = memory.state.clientId ?? first ?? preserved;
      journal.note({ kind: 'clear' });
      savedReset = journal.commit();
      const reset = savedReset;
      void reset?.then(
        () => {
          if (savedReset === reset) preserved = undefined;
        },
        () => {},
      );
    },
    commit(): Promise<void> | undefined {
      if (failure) return Promise.reject(failure);
      if (!dirty) return running?.promise;
      if (closing) return Promise.reject(fileError(path, 'Closed MQTT session file'));
      if (!waiting) {
        waiting = Promise.withResolvers<void>();
        // Collect the changes of this turn. A running batch starts its successor when SQLite acknowledges it.
        if (!running) setImmediate(start);
      }
      return waiting.promise;
    },
  };
  const beginFirstConnect = async (clientId: string): Promise<void> => {
    const error = journal.unavailable(clientId);
    if (error) throw error;
    if (clientId === '' || !validateMqttString(clientId))
      throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Invalid MQTT Client Identifier');
    if (memory.holdsSession()) return;
    if (first === null) {
      first = clientId;
      dirty = true;
    }
    await journal.commit();
  };
  const finish = async (): Promise<void> => {
    await released();
    // A handler that settled just before this call records its delivery after a few more microtasks.
    await new Promise<void>((resolve) => {
      setImmediate(resolve);
    });
    await shutdown();
    await savedReset;
    if (lostDelivery && failure) throw failure instanceof MqttError ? failure : fileError(path, failure);
  };
  // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost developer experience. An async close would wrap the shared promise. Callers could no longer compare the promises of close and async disposal as 'a session file has one owner until close' does in test/session-file.test.ts.
  const close = (): Promise<void> => {
    if (closed) return closed;
    if (observer || (inUse() && !isEnding()))
      return Promise.reject(new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Disconnect before closing MQTT session file ' + path));
    driver?.close();
    closed = finish();
    return closed;
  };
  const state = Object.freeze({
    ...methods,
    ...memory.state,
    get clientId() {
      return memory.state.clientId;
    },
    get inFlight() {
      return memory.state.inFlight;
    },
    created: snapshot.created,
    firstConnectPending: snapshot.first ?? undefined,
    close,
    [Symbol.asyncDispose]: close,
  });
  const { binding, inUse, isEnding, released } = bind(
    memory,
    journal,
    state,
    beginFirstConnect,
    {
      attach(events, subscriptions: readonly SessionFileSubscription[]) {
        // A reset by this client would still reach the disk and delete what the next process has to continue.
        if (closed) throw closedFile();
        if (observer || inUse())
          throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT session file already has a client: ' + path);
        const targets: FilterTarget[] = [];
        for (const { topic, onMessage } of subscriptions) {
          if (!isHandler(onMessage)) continue;
          const conflicts = ([filter, { handler }]: FilterTarget): boolean => filter === topic && handler !== onMessage;
          if (handlers?.some(conflicts) === true || targets.some(conflicts))
            throw invalid('MQTT session file got two different handlers for the subscription ' + topic);
          targets.push([topic, routeTarget(onMessage, nodeBytes)]);
        }
        observer = events;
        driver?.attached(true);
        offered = targets;
      },
      detach() {
        observer = undefined;
        driver?.attached(false);
        offered = [];
      },
      attached: (client) => observer !== undefined && observer !== client,
      fallbackQos() {
        // The file does not say which subscriptions had handlers. One name shows that the application knows them.
        const known = memory.fallbackQos();
        return snapshot.qos > known && routes.unnamed(offered) ? snapshot.qos : known;
      },
      resumed() {
        routes.complete(offered);
      },
    },
    driver,
  );
  if (driver && snapshot.box) {
    driver.open(snapshot.box, (take) => {
      try {
        const { outbox, buffers } = take();
        worker.postMessage({ outbox }, buffers);
      } catch (error) {
        fail(fileError(path, error));
      }
    });
  }
  return {
    state,
    binding,
    created: state.created,
    firstConnectPending: state.firstConnectPending,
    beginFirstConnect,
    batches: () => batches,
    async idle() {
      await (waiting ?? running)?.promise;
    },
    fail,
    shutdown,
  };
}
