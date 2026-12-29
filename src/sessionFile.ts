import { resolve } from 'node:path';
import { Worker } from 'node:worker_threads';
import { MqttError } from './mqttError.js';
import { capturePublication } from './publication.js';
import { bindSessionState, registerSessionBinding, type SessionBinding, type SessionLease } from './sessionState.js';
import type { Batch, Change, Reply, Snapshot } from './sessionFileWorker.js';
import type { ReadonlyDeep } from './util/bytes.js';
import { validateMqttString, validateTopicName } from './util/validateTopic.js';
import { encodePacket, PacketDecoder } from './wireCodec.js';

class SessionFileError extends Error {
  readonly code: 'ERR_MQTT_SESSION_STORE' | 'ERR_MQTT_SESSION_IN_USE';
  constructor(cause: unknown, busy = false) {
    super(busy ? 'MQTT session file already in use' : 'MQTT session file failed', { cause });
    this.code = busy ? 'ERR_MQTT_SESSION_IN_USE' : 'ERR_MQTT_SESSION_STORE';
  }
}

export interface SessionFileStore {
  readonly binding: SessionBinding;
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

function restore({ client, qos, pending, exchanges, delivered }: ReadonlyDeep<Snapshot>): SessionBinding {
  const memory = bindSessionState();
  if (client === null) return memory;
  if (!validateMqttString(client)) throw new SessionFileError('Invalid Client Identifier');
  const lease = memory.claim(client);
  if (lease instanceof MqttError) throw lease;
  // Replay into a new state. The real CONNACK on the next connection checks its limits against these publications.
  lease.resume(
    {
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
    },
    false,
  );
  lease.setCleanStartPending(pending);
  // No SUBACK from the old process can lower its last unanswered request.
  lease.granted(qos);
  for (const { id, topic, packet } of exchanges) {
    if (!validateTopicName(topic)) throw new SessionFileError('Invalid stored topic');
    if (packet === null) {
      lease.record(capturePublication(topic, '', undefined, true, 0, maximumPacketSize, 2), id);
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
      throw new SessionFileError('Invalid stored PUBLISH');
    lease.record(capturePublication(topic, publish.payload, publish, true, maximumPacketSize, maximumPacketSize, publish.qos), id);
  }
  for (const id of delivered) lease.inbound.delivered(id, lease.inbound.begin(id));
  void lease.release();
  return memory;
}

interface Journal {
  readonly note: (change: ReadonlyDeep<Change | { kind: 'pending'; pending: boolean } | { kind: 'subscription' }>) => void;
  readonly commit: NonNullable<SessionLease['commit']>;
  readonly unavailable: (clientId: string) => MqttError | undefined;
}

function bind(memory: SessionBinding, { note, commit, unavailable }: Journal): SessionBinding {
  let current: SessionLease | undefined;
  const binding: SessionBinding = {
    ...memory,
    drop() {
      current = undefined;
      note({ kind: 'clear' });
      return memory.drop();
    },
    claim(clientId, cleanStart) {
      const lease = unavailable(clientId) ?? memory.claim(clientId, cleanStart);
      if (lease instanceof MqttError) return lease;
      current = lease;
      const { inbound } = lease;
      return {
        ...lease,
        commit,
        setCleanStartPending(pending) {
          if (current !== lease) return;
          lease.setCleanStartPending(pending);
          if (memory.holdsSession()) note({ kind: 'pending', pending: pending || memory.requiresCleanStart() });
        },
        resume(connection, adopt) {
          const fresh = !connection.sessionPresent || !memory.holdsSession();
          const result = lease.resume(connection, adopt);
          if (fresh && !(result instanceof MqttError)) note({ kind: 'clear' });
          return result;
        },
        record(publication, id) {
          if (current !== lease) return;
          lease.record(publication, id);
          const { topic, payload, qos = 1, retain, properties } = publication;
          // Only the encoder's new buffer may be transferred. The application and the resend map both keep their bytes.
          const packet = encodePacket({ cmd: 'publish', topic, payload, qos, retain, dup: false, messageId: id, ...properties });
          note({ kind: 'publish', id, topic, packet: packet.buffer });
        },
        received(id, code, resent) {
          if (current !== lease) return;
          lease.received(id, code, resent);
          note({ kind: code < 128 ? 'release' : 'remove', id });
        },
        settle(id, code, resent) {
          if (current !== lease) return;
          lease.settle(id, code, resent);
          note({ kind: 'remove', id });
        },
        forget(id) {
          if (current !== lease) return;
          lease.forget(id);
          note({ kind: 'remove', id });
        },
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
            if (handling && inbound.phase(id) === 'delivered') note({ kind: 'delivered', id });
          },
          release(id) {
            const result = inbound.release(id);
            if (result === 'released') note({ kind: 'complete', id });
            return result;
          },
        },
        requested(qos) {
          lease.requested(qos);
          note({ kind: 'subscription' });
        },
        answered(qos) {
          lease.answered(qos);
          note({ kind: 'subscription' });
        },
        granted(qos) {
          lease.granted(qos);
          note({ kind: 'subscription' });
        },
        release(): Promise<void> | undefined {
          if (current === lease) current = undefined;
          void lease.release();
          return commit();
        },
      };
    },
  };
  registerSessionBinding(binding);
  return binding;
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

export async function openSessionStore(path: string): Promise<SessionFileStore> {
  const options = { workerData: resolve(path), execArgv: workerArguments() };
  const worker = import.meta.url.endsWith('.ts')
    ? new Worker(new URL('./sessionFileWorker.ts', import.meta.url), options)
    : new Worker(new URL('./sessionFileWorker.js', import.meta.url), options);
  let ready: PromiseWithResolvers<ReadonlyDeep<Snapshot>> | undefined = Promise.withResolvers<ReadonlyDeep<Snapshot>>();
  const exited = Promise.withResolvers<void>();
  let failure: Readonly<Error> | undefined;
  let closing = false;
  let batches = 0;
  let changes: Change[] = [];
  let pending = false;
  let dirty = false;
  let running: PromiseWithResolvers<void> | undefined;
  let waiting: PromiseWithResolvers<void> | undefined;
  const fail = (error: Readonly<Error>): void => {
    if (failure) return;
    failure = error;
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
    dirty = false;
    batches++;
    try {
      worker.postMessage(batch, transfer);
    } catch (error) {
      fail(new SessionFileError(error));
    }
  };
  worker.on('message', (reply: ReadonlyDeep<Reply>) => {
    if (reply === 'committed') {
      running?.resolve();
      running = undefined;
      start();
    } else if ('error' in reply) fail(new SessionFileError(reply.error, reply.busy));
    else ready?.resolve(reply);
  });
  worker.on('error', (error) => {
    fail(new SessionFileError(error));
  });
  worker.on('exit', (code) => {
    if (!closing || running || waiting) fail(new SessionFileError('Unexpected worker exit ' + String(code)));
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
  let memory: SessionBinding;
  try {
    if (first !== null && (first === '' || !validateMqttString(first)))
      throw new SessionFileError('Invalid first CONNECT identifier');
    memory = restore(snapshot);
  } catch (error) {
    await shutdown();
    throw new SessionFileError(error);
  }
  pending = snapshot.pending;
  const journal: Journal = {
    unavailable: (clientId) =>
      first !== null && first !== clientId
        ? new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT session file has an unanswered CONNECT with another Client Identifier')
        : failure || closing
          ? new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT session file is unavailable', { cause: failure })
          : undefined,
    note(change) {
      dirty = true;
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
    commit(): Promise<void> | undefined {
      if (failure) return Promise.reject(failure);
      if (!dirty) return running?.promise;
      if (closing) return Promise.reject(new SessionFileError('Closed MQTT session file'));
      if (!waiting) {
        waiting = Promise.withResolvers<void>();
        // Collect the changes of this turn. A running batch starts its successor when SQLite acknowledges it.
        if (!running) setImmediate(start);
      }
      return waiting.promise;
    },
  };
  return {
    binding: bind(memory, journal),
    created: snapshot.created,
    firstConnectPending: snapshot.first ?? undefined,
    async beginFirstConnect(clientId) {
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
    },
    batches: () => batches,
    async idle() {
      await (waiting ?? running)?.promise;
    },
    fail,
    shutdown,
  };
}
