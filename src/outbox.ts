import { claimSender } from './outboxSender.js';
import type { BoxSender } from './outboxProtocol.js';
import { isAbortSignal } from './util/signal.js';
import { hash, randomUUID } from 'node:crypto';
import { capturePublication, type PublishProperties } from './publication.js';
import { maxMqttPacketBytes, publishSize } from './publicationAdmission.js';
import { openFile, type SessionFile, type SessionFileOptions } from './sessionFile.js';
import { MqttError } from './mqttError.js';
import {
  outboxTime,
  type BoxCounts,
  type BoxCommand,
  type BoxResponse,
  type BoxDriver,
  type ResultPage,
} from './outboxProtocol.js';
import type { ReadonlyBytes, ReadonlyDeep } from './util/bytes.js';
import { checkOptionNames } from './util/knownOptions.js';
import { validateMqttString, validateTopicName } from './util/validateTopic.js';
import { encodePacket } from './wireCodec.js';

/** The limits of an outbox, the handler of its results and the settings of its file. */
export interface OutboxOptions extends SessionFileOptions {
  /** Record up to 64 available results together. A rejection or crash before collection can repeat the page. */
  onResults: (this: void, results: readonly OutboxResult[]) => void | Promise<void>;
  /** Maximum concurrent outbox exchanges once a sender attaches. Defaults to 16. */
  maxInFlight?: number;
  /** Includes results awaiting collection. Defaults to 10,000. */
  maxItems?: number;
  /** Charged storage, including ID and metadata. Defaults to 64 MiB. */
  maxBytes?: number;
  /** Full packet size without a Topic Alias. Defaults to 1 MiB. */
  maxEntryBytes?: number;
  /** Number of concurrent adds, including their commits. Defaults to 64. */
  maxPendingAdds?: number;
  /** Combined charge of pending adds. Defaults to 4 MiB. */
  maxPendingBytes?: number;
  /** Calls waiting for admission. Defaults to 1,024. */
  maxWaitingAdds?: number;
  /** Combined charge of waiting calls. Defaults to 4 MiB. */
  maxWaitingBytes?: number;
}

/** The MQTT properties of a message that `add()` stores, its local ID, and whether the call waits for room. */
export interface OutboxAddOptions extends Omit<PublishProperties, 'correlationData' | 'retain'> {
  /** Wait for staging and storage space in call order. Defaults to false. */
  wait?: boolean;
  /** Cancel before admission. A storage request already admitted runs to completion. */
  signal?: AbortSignal;
  /** Bytes that tell the sender of a request which reply belongs to it. `add()` copies them. */
  correlationData?: ReadonlyBytes;
  /** Serialize retained updates and empty retained deletions on this exact topic within this outbox. */
  retain?: boolean;
  /** Local ID of 1 through 256 MQTT UTF-8 bytes. Omit for a fresh UUID on every call. */
  id?: string;
}

/** What `add()` returns once the entry is saved. */
export interface OutboxReceipt {
  /** The local ID of the entry. */
  readonly id: string;
  /** When the entry was added, in UTC milliseconds. */
  readonly addedAt: number;
  /** When the message expires, in UTC milliseconds. Absent without a `messageExpiryInterval`. */
  readonly expiresAt?: number;
}

/**
 * The final outcome of an entry.
 *
 * - `accepted`: the broker has the message.
 * - `refused`: the broker refused the message.
 * - `expired`: no new attempt could start before the message expired. An earlier attempt may have reached the broker.
 * - `unsendable`: a limit of the broker or of the client does not allow the message.
 */
export type OutboxResult = OutboxReceipt & {
  /** When the outcome was decided, in UTC milliseconds. */
  readonly finishedAt: number;
  /** True when an earlier attempt may have reached the broker, whatever the outcome says. */
  readonly priorDeliveryPossible: boolean;
} & (
    | {
        readonly kind: 'accepted';
        /** 0 means success. 16 means that nobody was subscribed to the topic. */
        readonly reasonCode: 0 | 16;
      }
    | {
        readonly kind: 'refused';
        /** The reason code of the PUBACK, 0x80 or above. */
        readonly reasonCode: number;
      }
    | { readonly kind: 'expired' }
    | {
        readonly kind: 'unsendable';
        /**
         * `maximum-qos`, `retain-unavailable` and `packet-size` are limits from the CONNACK of the broker. `local-limit` is a
         * limit from the options of the client.
         */
        readonly reason: 'maximum-qos' | 'retain-unavailable' | 'packet-size' | 'local-limit';
      }
  );

/**
 * What `lookup()` finds. A `queued` entry waits to be sent. A `linked` entry has a Packet Identifier and no outcome yet.
 * Every other entry is an `OutboxResult`.
 */
export type OutboxEntry =
  | (OutboxReceipt & { readonly kind: 'queued' })
  | (OutboxReceipt & {
      readonly kind: 'linked';
      /** The Packet Identifier of its PUBLISH. */
      readonly messageId: number;
    })
  | OutboxResult;

let settledError: (result: OutboxResult) => OutboxSettledError;

/** An identical add arrived after a terminal decision. Use a new ID to request a new publication. */
export class OutboxSettledError extends MqttError {
  declare readonly code: 'ERR_MQTT_INVALID_ARGUMENT';
  declare readonly fatal: false;
  /** The outcome of the entry that already had this ID. */
  readonly result: OutboxResult;

  private constructor(result: OutboxResult) {
    super('ERR_MQTT_INVALID_ARGUMENT', 'MQTT outbox entry already settled');
    this.name = 'OutboxSettledError';
    this.result = result;
  }

  static {
    settledError = (result) => new OutboxSettledError(result);
  }
}

/** The state of an outbox at one moment. A commit that is in progress is not in the counts yet. */
export interface OutboxStats {
  /** Entries that wait to be sent. */
  readonly queued: number;
  /** Entries that have a Packet Identifier and no outcome yet. */
  readonly linked: number;
  /** Saved outcomes that the worker has not collected yet. It collects them after `onResults` fulfills. */
  readonly results: number;
  /** The storage that all entries take of `maxBytes`. */
  readonly bytes: number;
  /** Calls of `add()` whose commit has not finished. The limit is `maxPendingAdds`. */
  readonly pendingAdds: number;
  /** The storage that those calls need. The limit is `maxPendingBytes`. */
  readonly pendingBytes: number;
  /** Calls of `add()` with `wait: true` that wait for room. The limit is `maxWaitingAdds`. */
  readonly waitingAdds: number;
  /** The storage that those calls need. The limit is `maxWaitingBytes`. */
  readonly waitingBytes: number;
  /** When the oldest entry without an outcome was added, in UTC milliseconds. Absent when there is none. */
  readonly oldestAddedAt?: number;
  /**
   * The part that sends the entries. It is `detached` while no client uses the outbox, `connecting` during an attempt,
   * `waiting` between the attempts of a reconnecting client, `ready` while it can send and `failed` after a storage error.
   */
  readonly sender: 'detached' | 'connecting' | 'ready' | 'waiting' | 'failed';
  /** The outcomes that `onResults` received and that the worker has not collected yet. Absent when there are none. */
  readonly reporting?: {
    /** The local IDs of those entries. */
    readonly ids: readonly string[];
    /** How many times `onResults` failed for them. */
    readonly failures: number;
    /** When the client calls `onResults` again, in UTC milliseconds. Absent while a call is running. */
    readonly retryAt?: number;
  };
}

/**
 * Messages in a local file that the client sends once it is connected. The file is also the session state of that client.
 */
export interface Outbox extends SessionFile {
  /** Capture the bytes now. Fulfill after local commit. The ID never appears on the wire. */
  add(topic: string, payload: string | ReadonlyBytes, options?: Readonly<OutboxAddOptions>): Promise<OutboxReceipt>;
  /** Wait until the worker collects the results of additions requested before this call. */
  drain(
    options?: Readonly<{
      /** Stops waiting. The entries stay in the outbox. */
      signal?: AbortSignal;
    }>,
  ): Promise<void>;
  /** Read committed work. A result acknowledged by onResults can already have been collected. */
  lookup(id: string): Promise<OutboxEntry | undefined>;
  /** Last committed worker counts and current local reservations. */
  stats(): OutboxStats;
}

function invalid(reason: string): MqttError {
  return new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Invalid MQTT outbox ' + reason);
}
function capacity(limit: string): MqttError {
  return new MqttError('ERR_MQTT_CAPACITY', 'MQTT outbox exceeds ' + limit);
}
const addNames: Readonly<Record<keyof OutboxAddOptions, 0>> = {
  wait: 0,
  signal: 0,
  id: 0,
  retain: 0,
  correlationData: 0,
  contentType: 0,
  messageExpiryInterval: 0,
  payloadFormatIndicator: 0,
  responseTopic: 0,
  userProperties: 0,
};

function isObject(value: unknown): boolean {
  return typeof value === 'object' && value !== null;
}
function validId(id: string): void {
  if (typeof id !== 'string' || id.length === 0 || id.length > 256 || !validateMqttString(id) || Buffer.byteLength(id) > 256)
    throw invalid('id');
}

interface Request {
  readonly command: BoxCommand;
  readonly deferred: PromiseWithResolvers<BoxResponse>;
}

/** Open a Node outbox without a connection. Additions and result reporting work offline. */
export async function openOutbox(path: string, options: Readonly<OutboxOptions>): Promise<Outbox> {
  if (!isObject(options)) throw invalid('options');
  const {
    handlers,
    onResults,
    maxInFlight = 16,
    maxItems = 10_000,
    maxBytes = 64 * 1024 * 1024,
    maxEntryBytes = 1024 * 1024,
    maxPendingAdds = 64,
    maxPendingBytes = 4 * 1024 * 1024,
    maxWaitingAdds = 1024,
    maxWaitingBytes = 4 * 1024 * 1024,
    ...rest
  } = options;
  checkOptionNames(rest, 'outbox');
  if (typeof onResults !== 'function') throw invalid('onResults');
  for (const [name, value] of Object.entries({
    maxInFlight,
    maxItems,
    maxBytes,
    maxEntryBytes,
    maxPendingAdds,
    maxPendingBytes,
    maxWaitingAdds,
    maxWaitingBytes,
  }))
    if (!Number.isSafeInteger(value) || value < 1) throw invalid(name);
  if (maxInFlight > 65_535) throw invalid('maxInFlight');

  let send: Parameters<BoxDriver['open']>[1] | undefined;
  let closed = false;
  let attached = false;
  let sender: BoxSender | undefined;
  let state: OutboxStats['sender'] = 'detached';
  let failure: Readonly<Error> | undefined;
  let counts: BoxCounts = { queued: 0, linked: 0, results: 0, bytes: 0 };
  let capturing = 0;
  let pendingAdds = 0;
  let pendingBytes = 0;
  let lookups = 0;
  let reporting: OutboxStats['reporting'];
  let reportPending = false;
  let expiryPending = false;
  let scheduledExpiry: number | undefined;
  let timer: NodeJS.Timeout | undefined;
  let retry: NodeJS.Timeout | undefined;
  let staged: Request[] = [];
  const submitted: Request[][] = [];

  function available(): void {
    if (closed) throw new MqttError('ERR_MQTT_CLOSING', 'MQTT outbox is closing');
    if (failure instanceof Error) throw failure;
  }

  function flush(): void {
    if (!staged.length || !send || failure) return;
    const batch = staged;
    staged = [];
    submitted.push(batch);
    const buffers: ArrayBuffer[] = [];
    const outbox = batch.map(({ command }) => {
      if (command.kind === 'add') buffers.push(command.packet);
      return command;
    });
    send(() => ({ outbox, buffers }));
  }

  async function request(make: () => BoxCommand): Promise<BoxResponse> {
    available();
    const deferred = Promise.withResolvers<BoxResponse>();
    staged.push({ command: make(), deferred });
    if (staged.length === 1) setImmediate(flush);
    return deferred.promise;
  }

  type Addition = Extract<BoxCommand, { kind: 'add' }>;
  type Turn = { run: () => boolean; cancel: (error: unknown) => void };
  type Drain = { until?: bigint; finish: () => void; cancel: (error: unknown) => void };
  const queue = new Set<Turn>();
  const drains = new Set<Drain>();
  const retries = new Map<string, Set<() => void>>();
  let waitingAdds = 0;
  let waitingBytes = 0;
  let checking = 0;
  let probes = 0;

  function pump(): void {
    if (closed || failure) return;
    for (const turn of queue) if (!turn.run()) break;
  }

  function space(size: number): boolean {
    return pendingAdds < maxPendingAdds && size <= maxPendingBytes - pendingBytes;
  }

  function fits(size: number): boolean {
    return (
      counts.queued + counts.linked + counts.results + pendingAdds < maxItems && size <= maxBytes - counts.bytes - pendingBytes
    );
  }

  function receipt(reply: ReadonlyDeep<BoxResponse>): OutboxReceipt {
    if (reply.kind === 'receipt') return reply.receipt;
    if (reply.kind === 'settled') throw settledError(reply.result);
    if (reply.kind === 'maxBytes' || reply.kind === 'maxItems') throw capacity(reply.kind);
    if (reply.kind === 'conflict') throw invalid('id already belongs to different input');
    throw new MqttError('ERR_MQTT_SESSION_STORE', 'Unexpected outbox reply');
  }

  async function commit(command: ReadonlyDeep<Addition>, size: number): Promise<OutboxReceipt> {
    pendingAdds++;
    pendingBytes += size;
    try {
      const result = request(() => command);
      // A retry behind a different blocked ID must see this insert before collection can remove it.
      for (const check of retries.get(command.id) ?? []) check();
      return receipt(await result);
    } finally {
      pendingAdds--;
      pendingBytes -= size;
      pump();
    }
  }

  function probe(command: ReadonlyDeep<Addition>) {
    const id = command.id;
    const digest = hash('sha256', new Uint8Array(command.packet), 'hex');
    return { kind: 'probe', id, digest } as const;
  }

  // Even a full wait queue can answer an existing ID. Only the digest crosses the worker boundary.
  async function existing(query: ReturnType<typeof probe>): Promise<OutboxReceipt | undefined> {
    checking++;
    try {
      const reply = await request(() => query);
      return reply.kind === 'missing' ? undefined : receipt(reply);
    } finally {
      checking--;
    }
  }

  async function waitForRoom(
    command: ReadonlyDeep<Addition>,
    size: number,
    stored: number,
    signal?: Readonly<AbortSignal>,
  ): Promise<OutboxReceipt> {
    const deferred = Promise.withResolvers<OutboxReceipt>();
    const id = command.id;
    const cancellation = signal && AbortSignal.any([signal]);
    // A worker reply can arrive after abort. Free the packet when the call leaves the queue.
    let waiting: ReadonlyDeep<Addition> | undefined = command;
    const query = command.generated ? undefined : probe(command);
    let probing = 0;
    function remove(): boolean {
      if (!queue.delete(turn)) return false;
      cancellation?.removeEventListener('abort', abort);
      waiting = undefined;
      waitingAdds--;
      waitingBytes -= size;
      const group = retries.get(id);
      group?.delete(check);
      if (group?.size === 0) retries.delete(id);
      return true;
    }
    function cancel(error: unknown): void {
      if (!remove()) return;
      deferred.reject(error);
      pump();
    }
    function abort(): void {
      cancel(cancellation?.reason);
    }
    function check(): void {
      if (!query) return;
      probing++;
      probes++;
      void request(() => query).then((reply) => {
        probes--;
        probing--;
        if (reply.kind !== 'missing' && remove()) {
          try {
            deferred.resolve(receipt(reply));
          } catch (error) {
            deferred.reject(error);
          }
        }
        pump();
      }, cancel);
    }
    const turn = {
      cancel,
      run() {
        if (!waiting || probing || !space(size) || !fits(stored)) return false;
        const admitted = waiting;
        remove();
        deferred.resolve(commit(admitted, size));
        return true;
      },
    };
    queue.add(turn);
    waitingAdds++;
    waitingBytes += size;
    if (query) {
      let group = retries.get(id);
      if (!group) {
        group = new Set();
        retries.set(id, group);
      }
      group.add(check);
      check();
    }
    cancellation?.addEventListener('abort', abort, { once: true });
    if (cancellation?.aborted === true) abort();
    return deferred.promise;
  }

  function capture(topic: string, payload: string | ReadonlyBytes, given: Readonly<OutboxAddOptions>) {
    available();
    // A getter can call add again before this call has captured its packet.
    if (capturing && pendingAdds + capturing >= maxPendingAdds) throw capacity('maxPendingAdds');
    capturing++;
    try {
      if (!isObject(given) || !validateTopicName(topic)) throw invalid('topic or options');
      checkOptionNames(given, 'outbox add', addNames);
      const { wait = false, signal, id: supplied } = given;
      if (typeof wait !== 'boolean') throw invalid('wait');
      if (signal !== undefined && !isAbortSignal(signal)) throw invalid('signal');
      signal?.throwIfAborted();
      if (!wait && pendingAdds >= maxPendingAdds) throw capacity('maxPendingAdds');
      if (supplied !== undefined) validId(supplied);
      const id = supplied ?? randomUUID();
      const metadata = 256 + Buffer.byteLength(id);
      const budget = Math.min(maxEntryBytes, maxPendingBytes - (wait ? 0 : pendingBytes) - metadata, maxMqttPacketBytes);
      if (budget <= 0) throw capacity('maxPendingBytes');
      if (typeof payload === 'string' && payload.length > budget)
        throw capacity(budget === maxEntryBytes ? 'maxEntryBytes' : 'maxPendingBytes');
      const captured = capturePublication(topic, payload, given, true, budget, maxMqttPacketBytes, 1);
      const { properties, propertyBytes, payloadBytes, retain } = captured;
      const length = publishSize(Buffer.byteLength(topic), payloadBytes, propertyBytes, 1);
      if (length > maxEntryBytes || length > maxMqttPacketBytes) throw capacity('maxEntryBytes');
      const size = length + metadata;
      if (size > maxPendingBytes || (!wait && !space(size))) throw capacity('maxPendingBytes');
      const packet = encodePacket({
        cmd: 'publish',
        topic,
        payload: captured.payload,
        qos: 1,
        dup: false,
        retain,
        messageId: 1,
        ...properties,
      });
      const addedAt = outboxTime();
      const interval = properties?.messageExpiryInterval;
      const expiresAt = interval === undefined ? undefined : addedAt + interval * 1000;
      const stored = interval === 0 ? metadata : size;
      const command: Addition = {
        kind: 'add',
        id,
        generated: supplied === undefined,
        topic,
        packet: packet.buffer,
        addedAt,
        expiresAt,
        maxItems,
        maxBytes,
      };
      available();
      signal?.throwIfAborted();
      return { command, size, stored, signal, wait };
    } finally {
      capturing--;
    }
  }

  async function add(
    topic: string,
    payload: string | ReadonlyBytes,
    given: Readonly<OutboxAddOptions> = {},
  ): Promise<OutboxReceipt> {
    const { command, size, stored, signal, wait } = capture(topic, payload, given);
    if (!waitingAdds && (!wait || (space(size) && fits(stored)))) return commit(command, size);
    let error: MqttError | undefined;
    if (stored > maxBytes) error = capacity('maxBytes');
    else if (!wait) error = new MqttError('ERR_MQTT_CAPACITY', 'Earlier MQTT outbox additions are waiting for space');
    else if (waitingAdds >= maxWaitingAdds) error = capacity('maxWaitingAdds');
    else if (size > maxWaitingBytes - waitingBytes) error = capacity('maxWaitingBytes');
    if (error) {
      if (command.generated || checking >= 64) throw error;
      const known = await existing(probe(command));
      if (known) return known;
      throw error;
    }
    // Aborting a call releases its queue slot before the worker can finish its ID check.
    if (!command.generated && probes >= maxWaitingAdds + 64) throw capacity('concurrent ID checks');
    return waitForRoom(command, size, stored, signal);
  }

  // The worker observes next in command order. Earlier results can finish in any order.
  function fence(record?: (until: bigint) => void): void {
    void request(() => ({ kind: 'fence' })).then(
      (reply) => {
        if (reply.kind !== 'fence') return;
        record?.(BigInt(reply.next));
        const first = BigInt(reply.first);
        for (const drain of drains) if (drain.until !== undefined && first >= drain.until) drain.finish();
      },
      () => {
        // The store rejects every outstanding drain in fail.
      },
    );
  }

  async function drain(options: Readonly<{ signal?: AbortSignal }> = {}): Promise<void> {
    available();
    if (!isObject(options)) throw invalid('drain options');
    const { signal, ...rest } = options;
    checkOptionNames(rest, 'outbox drain');
    if (signal !== undefined && !isAbortSignal(signal)) throw invalid('signal');
    signal?.throwIfAborted();
    if (drains.size >= 64) throw capacity('concurrent drains');
    const deferred = Promise.withResolvers<void>();
    const cancellation = signal && AbortSignal.any([signal]);
    function remove(): void {
      cancellation?.removeEventListener('abort', abort);
      drains.delete(target);
      queue.delete(turn);
    }
    function abort(): void {
      target.cancel(cancellation?.reason);
    }
    const target: Drain = {
      finish() {
        remove();
        deferred.resolve();
      },
      cancel(error) {
        remove();
        deferred.reject(error);
      },
    };
    const turn = {
      cancel: target.cancel,
      run() {
        queue.delete(turn);
        fence((until) => {
          target.until = until;
        });
        return true;
      },
    };
    drains.add(target);
    queue.add(turn);
    cancellation?.addEventListener('abort', abort, { once: true });
    if (cancellation?.aborted === true) abort();
    pump();
    return deferred.promise;
  }

  async function lookup(id: string): Promise<OutboxEntry | undefined> {
    available();
    validId(id);
    if (lookups >= 64) throw capacity('concurrent lookups');
    lookups++;
    try {
      const reply = await request(() => ({ kind: 'lookup', id }));
      return reply.kind === 'lookup' ? reply.entry : undefined;
    } finally {
      lookups--;
    }
  }

  function stats(): OutboxStats {
    const { queued, linked, results, bytes, oldestAddedAt } = counts;
    return {
      queued,
      linked,
      results,
      bytes,
      pendingAdds: pendingAdds + capturing,
      pendingBytes,
      waitingAdds,
      waitingBytes,
      sender: failure ? 'failed' : state,
      ...(oldestAddedAt === undefined ? {} : { oldestAddedAt }),
      ...(reporting ? { reporting: { ...reporting, ids: [...reporting.ids] } } : {}),
    };
  }

  const stopped = (): boolean => closed || failure !== undefined;

  async function report(page: ResultPage, failures: number): Promise<void> {
    if (stopped()) return;
    const ids = page.map(({ result }) => result.id);
    reporting = { ids, failures };
    try {
      // Preserve the exact page across retries, even when a JavaScript callback changes its copy.
      await onResults(page.map(({ result }) => ({ ...result })));
    } catch {
      if (stopped()) return;
      const delay = Math.min(60_000, 1000 * 2 ** failures);
      reporting = { ids, failures: failures + 1, retryAt: outboxTime() + delay };
      retry = setTimeout(() => {
        void report(page, failures + 1);
      }, delay);
      return;
    }
    // A handler may have closed this file itself. Its return cannot acknowledge a page on a new handle.
    if (stopped()) return;
    const keys = page.map(({ sequence, result }) => ({ sequence, id: result.id }));
    const collecting = request(() => ({ kind: 'collect', keys }));
    if (drains.size) fence();
    const reply = await collecting.catch(() => undefined);
    reporting = undefined;
    if (reply?.kind === 'next') void report(reply.page, 0);
    else wake();
  }

  async function select(): Promise<void> {
    const reply = await request(() => ({ kind: 'next' })).catch(() => undefined);
    reportPending = false;
    if (reply?.kind === 'next') await report(reply.page, 0);
    else wake();
  }

  function wake(): void {
    if (stopped()) return;
    if (queue.size) pump();
    if (!reporting && !reportPending && counts.results) {
      reportPending = true;
      setImmediate(() => {
        void select();
      });
    }
    // A stream of lookups must not repeatedly postpone an expiry timer that is already due.
    if (expiryPending || scheduledExpiry === counts.nextExpiry) return;
    clearTimeout(timer);
    scheduledExpiry = counts.nextExpiry;
    if (counts.nextExpiry !== undefined) {
      const delay = Math.min(2_147_483_647, Math.max(0, counts.nextExpiry - outboxTime() - 999));
      timer = setTimeout(() => {
        scheduledExpiry = undefined;
        expiryPending = true;
        void request(() => ({ kind: 'expire' }))
          .catch(() => {})
          .then(() => {
            expiryPending = false;
            wake();
          });
      }, delay);
    }
  }

  function stop(error: Readonly<Error>): void {
    for (const turn of queue) turn.cancel(error);
    for (const drain of drains) drain.cancel(error);
    clearTimeout(timer);
    clearTimeout(retry);
  }

  const store = await openFile(
    path,
    handlers === undefined ? {} : { handlers },
    { add, drain, lookup, stats },
    {
      guard: () => counts.guard,
      attached(reserved) {
        attached = reserved;
        if (!sender) state = attached ? 'waiting' : 'detached';
      },
      claim(journal, rejoining) {
        state = 'connecting';
        sender = claimSender(maxInFlight, rejoining, journal, {
          counts: () => counts,
          request,
          detached() {
            sender = undefined;
            state = attached ? 'waiting' : 'detached';
          },
          state(status) {
            state = status;
          },
        });
        return sender;
      },
      committed(reply) {
        counts = reply.committed;
        sender?.committed(reply);
        wake();
      },
      open(initial, post) {
        counts = initial;
        send = post;
        setImmediate(wake);
      },
      reply(reply) {
        counts = reply.counts;
        const batch = submitted.shift();
        if (batch?.some(({ command }) => command.kind === 'add' || command.kind === 'expire') === true) sender?.wake();
        for (const [index, response] of reply.outbox.entries()) batch?.[index]?.deferred.resolve(response);
        wake();
      },
      fail(error) {
        failure = error;
        sender?.fail(error);
        stop(error);
        for (const batch of [...submitted, staged]) for (const item of batch) item.deferred.reject(error);
        submitted.length = 0;
        staged = [];
      },
      close() {
        closed = true;
        stop(new MqttError('ERR_MQTT_CLOSING', 'MQTT outbox is closing'));
        flush();
      },
      busy: () => submitted.length > 0 || staged.length > 0,
    },
  );
  return store.state;
}
