import { claimSender } from './outboxSender.js';
import type { BoxSender } from './outboxProtocol.js';
import { randomUUID } from 'node:crypto';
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
import type { ReadonlyBytes } from './util/bytes.js';
import { validateMqttString, validateTopicName } from './util/validateTopic.js';
import { encodePacket } from './wireCodec.js';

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
}

export interface OutboxAddOptions extends Omit<PublishProperties, 'correlationData' | 'retain'> {
  correlationData?: ReadonlyBytes;
  /** Serialize retained updates and empty retained deletions on this exact topic within this outbox. */
  retain?: boolean;
  /** Local ID of 1 through 256 MQTT UTF-8 bytes. Omit for a fresh UUID on every call. */
  id?: string;
}

export interface OutboxReceipt {
  readonly id: string;
  readonly addedAt: number;
  readonly expiresAt?: number;
}

export type OutboxResult = OutboxReceipt & {
  readonly finishedAt: number;
  readonly priorDeliveryPossible: boolean;
} & (
    | { readonly kind: 'accepted'; readonly reasonCode: 0 | 16 }
    | { readonly kind: 'refused'; readonly reasonCode: number }
    | { readonly kind: 'expired' }
    | { readonly kind: 'unsendable'; readonly reason: 'maximum-qos' | 'retain-unavailable' | 'packet-size' | 'local-limit' }
  );

export type OutboxEntry =
  | (OutboxReceipt & { readonly kind: 'queued' })
  | (OutboxReceipt & { readonly kind: 'linked'; readonly messageId: number })
  | OutboxResult;

let settledError: (result: OutboxResult) => OutboxSettledError;

/** An identical add arrived after a terminal decision. Use a new ID to request a new publication. */
export class OutboxSettledError extends MqttError {
  declare readonly code: 'ERR_MQTT_INVALID_ARGUMENT';
  declare readonly fatal: false;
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

export interface OutboxStats {
  readonly queued: number;
  readonly linked: number;
  readonly results: number;
  readonly bytes: number;
  readonly pendingAdds: number;
  readonly pendingBytes: number;
  readonly oldestAddedAt?: number;
  readonly sender: 'detached' | 'connecting' | 'ready' | 'waiting' | 'failed';
  readonly reporting?: {
    readonly ids: readonly string[];
    readonly failures: number;
    readonly retryAt?: number;
  };
}

export interface Outbox extends SessionFile {
  /** Capture the bytes now. Fulfill after local commit. The ID never appears on the wire. */
  add(topic: string, payload: string | ReadonlyBytes, options?: Readonly<OutboxAddOptions>): Promise<OutboxReceipt>;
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
    onResults,
    maxInFlight = 16,
    maxItems = 10_000,
    maxBytes = 64 * 1024 * 1024,
    maxEntryBytes = 1024 * 1024,
    maxPendingAdds = 64,
    maxPendingBytes = 4 * 1024 * 1024,
  } = options;
  if (typeof onResults !== 'function') throw invalid('onResults');
  for (const [name, value] of Object.entries({ maxInFlight, maxItems, maxBytes, maxEntryBytes, maxPendingAdds, maxPendingBytes }))
    if (!Number.isSafeInteger(value) || value < 1) throw invalid(name);
  if (maxInFlight > 65_535) throw invalid('maxInFlight');

  let send: Parameters<BoxDriver['open']>[1] | undefined;
  let closed = false;
  let attached = false;
  let sender: BoxSender | undefined;
  let state: OutboxStats['sender'] = 'detached';
  let failure: Readonly<Error> | undefined;
  let counts: BoxCounts = { queued: 0, linked: 0, results: 0, bytes: 0 };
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

  async function add(
    topic: string,
    payload: string | ReadonlyBytes,
    given: Readonly<OutboxAddOptions> = {},
  ): Promise<OutboxReceipt> {
    available();
    if (pendingAdds >= maxPendingAdds) throw capacity('maxPendingAdds');
    pendingAdds++;
    let reserved = 0;
    try {
      if (!isObject(given) || !validateTopicName(topic)) throw invalid('topic or options');
      for (const field of ['qos', 'tag', 'signal', 'wait', 'expiresAt']) if (field in given) throw invalid(field);
      const supplied = given.id;
      if (supplied !== undefined) validId(supplied);
      const id = supplied ?? randomUUID();
      const metadata = 256 + Buffer.byteLength(id);
      const budget = Math.min(maxEntryBytes, maxPendingBytes - pendingBytes - metadata, maxMqttPacketBytes);
      if (budget <= 0) throw capacity('maxPendingBytes');
      if (typeof payload === 'string' && payload.length > budget)
        throw capacity(budget === maxEntryBytes ? 'maxEntryBytes' : 'maxPendingBytes');
      const captured = capturePublication(topic, payload, given, true, budget, maxMqttPacketBytes, 1);
      const { properties, propertyBytes, payloadBytes, retain } = captured;
      const length = publishSize(Buffer.byteLength(topic), payloadBytes, propertyBytes, 1);
      if (length > maxEntryBytes || length > maxMqttPacketBytes) throw capacity('maxEntryBytes');
      if (length + metadata > maxPendingBytes - pendingBytes) throw capacity('maxPendingBytes');
      reserved = length + metadata;
      pendingBytes += reserved;
      // The encoder allocates a complete packet synchronously. Transfer only its exact private buffer.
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
      const reply = await request(() => ({
        kind: 'add',
        id,
        generated: supplied === undefined,
        topic,
        packet: packet.buffer,
        addedAt,
        expiresAt,
        maxItems,
        maxBytes,
      }));
      if (reply.kind === 'receipt') return reply.receipt;
      if (reply.kind === 'settled') throw settledError(reply.result);
      if (reply.kind === 'maxBytes' || reply.kind === 'maxItems') throw capacity(reply.kind);
      if (reply.kind === 'conflict') throw invalid('id already belongs to different input');
      throw new MqttError('ERR_MQTT_SESSION_STORE', 'Unexpected outbox reply');
    } finally {
      pendingAdds--;
      pendingBytes -= reserved;
    }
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
      pendingAdds,
      pendingBytes,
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
    const reply = await request(() => ({ kind: 'collect', keys })).catch(() => undefined);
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

  function stop(): void {
    clearTimeout(timer);
    clearTimeout(retry);
  }

  const store = await openFile(
    path,
    options,
    { add, lookup, stats },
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
        stop();
        for (const batch of [...submitted, staged]) for (const item of batch) item.deferred.reject(error);
        submitted.length = 0;
        staged = [];
      },
      close() {
        closed = true;
        stop();
        flush();
      },
      busy: () => submitted.length > 0 || staged.length > 0,
    },
  );
  return store.state;
}
