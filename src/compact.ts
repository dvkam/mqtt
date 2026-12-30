import { MqttError } from './mqttError.js';
import type { ReconnectingClient } from './reconnect.js';
import type { ClientSession, MessageHandler, PublishResult, ReceivedMessage } from './session.js';
import { isBytes, ownByteLength, variableByteIntegerSize, type ReadonlyBytes } from './util/bytes.js';
import { isAbortSignal } from './util/signal.js';
import { loneSurrogate } from './util/utf8.js';
import { validateTopicName } from './util/validateTopic.js';

const rawTag = 0x00;
const deflateRawTag = 0x01;
const maxVarint = 268_435_455;
const maxBatchItems = 65_535;
const maxTimeoutMs = 2_147_483_647;
const defaultMaxDecompressedBytes = 1_048_576;
const defaultMinCompressBytes = 64;
const defaultMaxItems = 32;
const defaultMaxBytes = 16_384;
const defaultMaxWaitMs = 10;

const textEncoder = new TextEncoder();

/** Options for `unpackBatch`. */
export interface UnpackBatchOptions {
  /**
   * Maximum items allowed in one batch body, an integer from 1 to 268,435,455.
   * Larger batches reject with `ERR_MQTT_RECEIVE_LIMIT`. Defaults to 65,535.
   */
  readonly maxItems?: number;
}

/** Options for `compressPayload`. */
export interface CompressOptions {
  /**
   * Payloads shorter than this many bytes stay raw with a 1-byte tag instead of running deflate-raw,
   * an integer from 0 to 268,435,455. Defaults to 64.
   */
  readonly minBytes?: number;
}

/** Options for `decompressPayload`. */
export interface DecompressOptions {
  /**
   * Maximum decompressed payload size in bytes, an integer from 1 to 268,435,455.
   * Larger payloads reject with `ERR_MQTT_RECEIVE_LIMIT` before buffering the rest of the stream.
   * Defaults to 1,048,576.
   */
  readonly maxDecompressedBytes?: number;
}

/** What `createCompactPublisher` publishes with: a connected session or a reconnecting client. */
export type CompactClient = Readonly<ClientSession> | Readonly<ReconnectingClient>;

/** Options for `createCompactPublisher`, which reads them once. */
export interface CompactPublisherOptions {
  /** Maximum messages packed into one MQTT PUBLISH frame, an integer from 1 to 65,535. Defaults to 32. */
  readonly maxItems?: number;
  /** Maximum uncompressed batch body size in bytes before flushing, an integer from 1 to 268,435,455. Defaults to 16,384. */
  readonly maxBytes?: number;
  /**
   * Maximum time in milliseconds the oldest buffered message waits before flushing, an integer from 0 to 2,147,483,647.
   * With 0, messages published in the same turn flush together on a microtask. Defaults to 10.
   */
  readonly maxWaitMs?: number;
  /**
   * Maximum buffered messages across all topics waiting to flush, an integer from `maxItems` to 2,147,483,647.
   * One more rejects with `ERR_MQTT_CAPACITY`. Defaults to 16,384, or to `maxItems` when that is more.
   */
  readonly maxPendingItems?: number;
  /** Whether to compress each batch body with deflate-raw when smaller than raw. Defaults to true. */
  readonly compress?: boolean;
  /**
   * Minimum batch body size in bytes before trying deflate-raw compression, an integer from 0 to 268,435,455.
   * Defaults to 64.
   */
  readonly minCompressBytes?: number;
}

/** Options for one `CompactPublisher.publish` call. */
export interface CompactPublishOptions {
  /** The QoS of the MQTT PUBLISH that carries the batch. Defaults to 0. */
  readonly qos?: 0 | 1 | 2;
  /** Wait for space in the client's publication pool and native write budget. Defaults to false. */
  readonly wait?: boolean;
  /** Cancels this item while it is still buffered, or withdraws the batch if every item in it cancels before sending. */
  readonly signal?: AbortSignal;
}

/** Buffers outbound publications per topic and QoS, packing each batch into one compact MQTT PUBLISH. */
export interface CompactPublisher {
  /**
   * Buffer `payload` for `topic` and return a promise that settles with the underlying MQTT PUBLISH outcome.
   * Copies a byte payload before returning so the caller may reuse or mutate its buffer.
   */
  publish(
    this: void,
    topic: string,
    payload: string | ReadonlyBytes,
    options?: Readonly<CompactPublishOptions & { qos?: 0 }>,
  ): Promise<void>;
  publish(
    this: void,
    topic: string,
    payload: string | ReadonlyBytes,
    options: Readonly<CompactPublishOptions & { qos: 1 | 2 }>,
  ): Promise<PublishResult>;
  publish(
    this: void,
    topic: string,
    payload: string | ReadonlyBytes,
    options?: Readonly<CompactPublishOptions>,
  ): Promise<void | PublishResult>;
  /** Flush all currently buffered batches and wait for in-flight batches to settle. */
  flush(this: void): Promise<void>;
  /** Stop accepting new publications, flush buffered batches and wait for in-flight batches to settle. */
  close(this: void): Promise<void>;
}

/** Options for `unpackMessages`, which reads them once. */
export interface UnpackMessagesOptions {
  /**
   * Maximum decompressed batch body size in bytes, an integer from 1 to 268,435,455.
   * Larger payloads reject with `ERR_MQTT_RECEIVE_LIMIT`. Defaults to 1,048,576.
   */
  readonly maxDecompressedBytes?: number;
  /**
   * Maximum messages allowed in a single batch frame, an integer from 1 to 268,435,455.
   * Larger batches reject with `ERR_MQTT_RECEIVE_LIMIT`. Defaults to 65,535.
   */
  readonly maxItems?: number;
}

function invalid(message: string): MqttError {
  return new MqttError('ERR_MQTT_INVALID_ARGUMENT', message);
}

function protocolError(message: string, cause?: unknown): MqttError {
  return new MqttError('ERR_MQTT_PROTOCOL', message, cause === undefined ? { fatal: false } : { fatal: false, cause });
}

function integerLimit(name: string, value: number, least: number, most: number): number {
  if (Number.isInteger(value) && value >= least && value <= most) return value;
  throw invalid('MQTT compact ' + name + ' must be an integer from ' + String(least) + ' to ' + String(most));
}

function encodeItemBytes(payload: unknown): Uint8Array<ArrayBuffer> {
  if (typeof payload === 'string') {
    if (loneSurrogate.test(payload)) throw invalid('MQTT compact payload is not well-formed UTF-16');
    const encoded = textEncoder.encode(payload);
    if (encoded.byteLength > maxVarint) throw invalid('MQTT compact payload exceeds maximum varint length');
    return encoded;
  }
  if (!isBytes(payload)) throw invalid('MQTT compact payload must be a string or a Uint8Array');
  const length = ownByteLength(payload);
  if (length > maxVarint) throw invalid('MQTT compact payload exceeds maximum varint length');
  return new Uint8Array(payload);
}

function readVarint(bytes: ReadonlyBytes, start: number): readonly [number, number] {
  let value = 0;
  let shift = 0;
  let offset = start;
  for (let width = 0; width < 4; width++) {
    const byte = bytes[offset];
    if (byte === undefined) throw protocolError('Truncated MQTT compact varint');
    offset++;
    if (width > 0 && byte === 0) throw protocolError('Non-canonical MQTT compact varint');
    value += (byte & 0x7f) * (1 << shift);
    if ((byte & 0x80) === 0) return [value, offset];
    shift += 7;
  }
  throw protocolError('Invalid MQTT compact varint');
}

function packEncodedItems(items: readonly ReadonlyBytes[], prefixByte?: number): Uint8Array<ArrayBuffer> {
  const count = items.length;
  if (count > maxVarint) throw invalid('MQTT compact batch item count exceeds maximum varint length');
  let bodyLength = variableByteIntegerSize(count);
  for (const item of items) {
    const length = ownByteLength(item);
    if (length > maxVarint) throw invalid('MQTT compact payload exceeds maximum varint length');
    bodyLength += variableByteIntegerSize(length) + length;
    if (bodyLength > maxVarint) throw invalid('MQTT compact batch exceeds maximum varint length');
  }
  const hasPrefix = prefixByte !== undefined;
  const output = new Uint8Array((hasPrefix ? 1 : 0) + bodyLength);
  let offset = 0;
  function appendVarint(value: number): void {
    let remaining = value;
    do {
      let byte = remaining & 0x7f;
      remaining >>>= 7;
      if (remaining > 0) byte |= 0x80;
      output[offset] = byte;
      offset++;
    } while (remaining > 0);
  }
  if (hasPrefix) {
    output[0] = prefixByte;
    offset = 1;
  }
  appendVarint(count);
  for (const item of items) {
    const length = ownByteLength(item);
    appendVarint(length);
    output.set(item, offset);
    offset += length;
  }
  return output;
}

/**
 * Synchronously pack `items` into a compact binary batch body: a varint item count followed by
 * each item's varint byte length and raw bytes.
 */
export function packBatch(items: readonly (string | ReadonlyBytes)[]): Uint8Array<ArrayBuffer> {
  if (!Array.isArray(items)) throw invalid('MQTT compact batch items must be an array');
  const encoded: Uint8Array<ArrayBuffer>[] = [];
  for (const item of items) encoded.push(encodeItemBytes(item));
  return packEncodedItems(encoded);
}

/**
 * Synchronously unpack a binary batch body produced by `packBatch` into an array of independent writable byte payloads.
 * Throws `ERR_MQTT_PROTOCOL` for malformed or truncated frames and `ERR_MQTT_RECEIVE_LIMIT` when item count exceeds `maxItems`.
 */
export function unpackBatch(bytes: ReadonlyBytes, options?: Readonly<UnpackBatchOptions>): Uint8Array<ArrayBuffer>[] {
  if (!isBytes(bytes)) throw invalid('MQTT compact batch must be a Uint8Array');
  const maxItems = integerLimit('maxItems', options?.maxItems ?? maxBatchItems, 1, maxVarint);
  const length = ownByteLength(bytes);
  if (length === 0) throw protocolError('Invalid MQTT compact batch: empty input');
  const [count, afterCount] = readVarint(bytes, 0);
  if (count > maxItems) throw new MqttError('ERR_MQTT_RECEIVE_LIMIT', 'MQTT compact batch item count exceeds maxItems');
  // Every item needs at least one byte for its length varint. Checking this upfront prevents oversized allocations.
  if (count > length - afterCount) throw protocolError('Truncated MQTT compact batch');
  const result: Uint8Array<ArrayBuffer>[] = [];
  let offset = afterCount;
  for (let index = 0; index < count; index++) {
    const [itemLength, itemStart] = readVarint(bytes, offset);
    const itemEnd = itemStart + itemLength;
    if (itemEnd > length) throw protocolError('Truncated MQTT compact batch item');
    result.push(bytes.slice(itemStart, itemEnd));
    offset = itemEnd;
  }
  if (offset !== length) throw protocolError('Unexpected trailing bytes in MQTT compact batch');
  return result;
}

async function deflateRaw(input: ReadonlyBytes): Promise<Uint8Array<ArrayBuffer>> {
  if (typeof CompressionStream !== 'function')
    throw invalid('MQTT compact compression needs CompressionStream. Pass compress: false to batch without compression.');
  const stream = new CompressionStream('deflate-raw');
  const writer = stream.writable.getWriter();
  const reader = stream.readable.getReader();
  let writeError: unknown;
  const writeDone = writer
    .write(new Uint8Array(input))
    .then(async () => {
      await writer.close();
    })
    .catch((error: unknown) => {
      writeError = error;
    });
  const chunks: Uint8Array[] = [];
  let total = 0;
  let readError: unknown;
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      chunks.push(value);
      total += value.byteLength;
    }
  } catch (error) {
    readError = error;
  } finally {
    await writeDone;
    reader.releaseLock();
    writer.releaseLock();
  }
  if (readError !== undefined || writeError !== undefined) throw readError ?? writeError;
  const output = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    output.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return output;
}

async function inflateRaw(compressed: ReadonlyBytes, maxDecompressedBytes: number): Promise<Uint8Array<ArrayBuffer>> {
  if (typeof DecompressionStream !== 'function') throw invalid('MQTT compact decompression needs DecompressionStream');
  const stream = new DecompressionStream('deflate-raw');
  const writer = stream.writable.getWriter();
  const reader = stream.readable.getReader();
  let writeError: unknown;
  const writeDone = writer
    .write(new Uint8Array(compressed))
    .then(async () => {
      await writer.close();
    })
    .catch((error: unknown) => {
      writeError = error;
    });
  const chunks: Uint8Array[] = [];
  let total = 0;
  let exceeded = false;
  let readError: unknown;
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      total += value.byteLength;
      if (total > maxDecompressedBytes) {
        exceeded = true;
        await reader.cancel().catch(() => {});
        break;
      }
      chunks.push(value);
    }
  } catch (error) {
    readError = error;
  } finally {
    await writeDone;
    reader.releaseLock();
    writer.releaseLock();
  }
  if (exceeded) throw new MqttError('ERR_MQTT_RECEIVE_LIMIT', 'Decompressed MQTT compact payload exceeds maxDecompressedBytes');
  if (readError !== undefined || writeError !== undefined)
    throw protocolError('Invalid MQTT compact compressed payload', readError ?? writeError);
  const output = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    output.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return output;
}

function wrapWithTag(tag: number, body: ReadonlyBytes): Uint8Array<ArrayBuffer> {
  const output = new Uint8Array(1 + ownByteLength(body));
  output[0] = tag;
  output.set(body, 1);
  return output;
}

/**
 * Wrap `payload` in a compact frame with a 1-byte header: `0x00` for raw bytes or `0x01` for deflate-raw.
 * Falls back to raw whenever the payload is below `minBytes` or compression does not shrink it, so output never
 * exceeds `rawLength + 1` bytes.
 */
export async function compressPayload(
  payload: string | ReadonlyBytes,
  options?: Readonly<CompressOptions>,
): Promise<Uint8Array<ArrayBuffer>> {
  const minBytes = integerLimit('minBytes', options?.minBytes ?? defaultMinCompressBytes, 0, maxVarint);
  const raw = encodeItemBytes(payload);
  if (raw.byteLength < minBytes) return wrapWithTag(rawTag, raw);
  const compressed = await deflateRaw(raw);
  if (compressed.byteLength < raw.byteLength) return wrapWithTag(deflateRawTag, compressed);
  return wrapWithTag(rawTag, raw);
}

/**
 * Unwrap a compact frame produced by `compressPayload` into writable bytes.
 * Enforces `maxDecompressedBytes` incrementally while inflating to bound memory against compression bombs.
 */
export async function decompressPayload(
  frame: ReadonlyBytes,
  options?: Readonly<DecompressOptions>,
): Promise<Uint8Array<ArrayBuffer>> {
  if (!isBytes(frame)) throw invalid('MQTT compact frame must be a Uint8Array');
  const maxDecompressedBytes = integerLimit(
    'maxDecompressedBytes',
    options?.maxDecompressedBytes ?? defaultMaxDecompressedBytes,
    1,
    maxVarint,
  );
  const length = ownByteLength(frame);
  if (length === 0) throw protocolError('Invalid MQTT compact frame: empty payload');
  const tag = frame[0];
  if (tag === rawTag) {
    if (length - 1 > maxDecompressedBytes)
      throw new MqttError('ERR_MQTT_RECEIVE_LIMIT', 'MQTT compact payload exceeds maxDecompressedBytes');
    return frame.slice(1);
  }
  if (tag === deflateRawTag) return inflateRaw(frame.subarray(1), maxDecompressedBytes);
  throw protocolError('Invalid MQTT compact frame tag');
}

interface BufferedItem {
  readonly payload: ReadonlyBytes;
  readonly encodedBytes: number;
  readonly outcome: PromiseWithResolvers<void | PublishResult>;
  readonly signal: AbortSignal | undefined;
  readonly observed: AbortSignal | undefined;
  settled: boolean;
  cleanup: (() => void) | undefined;
}

interface ActiveBucket {
  canFit(encodedBytes: number): boolean;
  add(payload: ReadonlyBytes, encodedBytes: number, signal?: AbortSignal): Promise<void | PublishResult>;
  flush(): void;
}

function isCompactClient(value: unknown): value is CompactClient {
  if (typeof value !== 'object' || value === null) return false;
  if ('publish' in value && typeof value.publish === 'function') return true;
  return 'session' in value && typeof value.session === 'function';
}

function bodySize(count: number, itemsEncodedBytes: number): number {
  return variableByteIntegerSize(count) + itemsEncodedBytes;
}

/**
 * Create a publisher that buffers outbound messages per `(topic, qos)` up to `maxItems`, `maxBytes` or `maxWaitMs`
 * and sends each batch as one compact MQTT PUBLISH frame. Every `publish()` promise settles with the outcome of its
 * batch's MQTT PUBLISH. Pair with `unpackMessages` on the subscriber.
 */
export function createCompactPublisher(client: CompactClient, options?: Readonly<CompactPublisherOptions>): CompactPublisher {
  if (!isCompactClient(client)) throw invalid('MQTT compact publisher requires a session or reconnecting client');
  const maxItems = integerLimit('maxItems', options?.maxItems ?? defaultMaxItems, 1, maxBatchItems);
  const maxBytes = integerLimit('maxBytes', options?.maxBytes ?? defaultMaxBytes, 1, maxVarint);
  const maxWaitMs = integerLimit('maxWaitMs', options?.maxWaitMs ?? defaultMaxWaitMs, 0, maxTimeoutMs);
  const maxPendingItems = integerLimit(
    'maxPendingItems',
    options?.maxPendingItems ?? Math.max(16_384, maxItems),
    maxItems,
    maxTimeoutMs,
  );
  const compress = options?.compress ?? true;
  if (typeof compress !== 'boolean') throw invalid('MQTT compact compress must be a boolean');
  const minCompressBytes = integerLimit('minCompressBytes', options?.minCompressBytes ?? defaultMinCompressBytes, 0, maxVarint);
  if (compress && typeof CompressionStream !== 'function')
    throw invalid('MQTT compact compression needs CompressionStream. Pass compress: false to batch without compression.');

  const buckets = new Map<string, ActiveBucket>();
  const submitOrder = new Map<string, Promise<void>>();
  const inFlight = new Set<Promise<void>>();
  let pendingItems = 0;
  let closed = false;
  let closing: Promise<void> | undefined;

  function openBucket(key: string, orderKey: string, topic: string, qos: 0 | 1 | 2, wait: boolean): ActiveBucket {
    const items: BufferedItem[] = [];
    let itemsEncodedBytes = 0;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let scheduled = false;
    let flushed = false;

    function detach(): void {
      if (timer !== undefined) clearTimeout(timer);
      if (buckets.get(key) === bucket) buckets.delete(key);
    }

    function schedule(): void {
      if (scheduled) return;
      scheduled = true;
      if (maxWaitMs === 0) {
        queueMicrotask(() => {
          flush();
        });
      } else {
        timer = setTimeout(() => {
          flush();
        }, maxWaitMs);
      }
    }

    function flush(): void {
      if (flushed) return;
      flushed = true;
      detach();
      if (items.length === 0) return;
      pendingItems -= items.length;

      const batchItems = items;
      const encodedTotal = itemsEncodedBytes;
      const batchController = new AbortController();
      let activeCount = 0;
      for (const item of batchItems) {
        item.cleanup?.();
        item.cleanup = undefined;
        if (item.settled) continue;
        if (item.signal?.aborted === true) {
          item.settled = true;
          item.outcome.reject(item.signal.reason);
          continue;
        }
        activeCount++;
        if (item.observed !== undefined && item.signal !== undefined) {
          const signal = item.signal;
          const observed = item.observed;
          const onAbort = (): void => {
            if (item.settled) return;
            item.settled = true;
            item.outcome.reject(signal.reason);
            activeCount--;
            if (activeCount === 0) batchController.abort(signal.reason);
          };
          item.cleanup = () => {
            observed.removeEventListener('abort', onAbort);
          };
          observed.addEventListener('abort', onAbort, { once: true });
        }
      }
      if (activeCount === 0) return;

      const previous = submitOrder.get(orderKey);
      const submitted = Promise.withResolvers<void>();
      submitOrder.set(orderKey, submitted.promise);

      const task = (async (): Promise<void> => {
        let publishPromise: Promise<void | PublishResult>;
        try {
          const payloads = batchItems.map((entry) => entry.payload);
          const uncompressedBodySize = bodySize(payloads.length, encodedTotal);
          let frame: Uint8Array<ArrayBuffer>;
          if (!compress || uncompressedBodySize < minCompressBytes) {
            frame = packEncodedItems(payloads, rawTag);
          } else {
            const body = packEncodedItems(payloads);
            const compressed = await deflateRaw(body);
            frame = compressed.byteLength < body.byteLength ? wrapWithTag(deflateRawTag, compressed) : wrapWithTag(rawTag, body);
          }

          if (previous !== undefined) await previous;
          if (activeCount === 0) return;

          const targetSession = 'session' in client ? await client.session() : client;
          if (activeCount === 0) return;

          publishPromise = targetSession.publish(topic, frame, {
            qos,
            wait,
            signal: batchController.signal,
          });
        } catch (error) {
          for (const item of batchItems) {
            item.cleanup?.();
            item.cleanup = undefined;
            if (!item.settled) {
              item.settled = true;
              item.outcome.reject(error);
            }
          }
          return;
        } finally {
          submitted.resolve();
          if (submitOrder.get(orderKey) === submitted.promise) submitOrder.delete(orderKey);
        }

        try {
          const result = await publishPromise;
          for (const item of batchItems) {
            item.cleanup?.();
            item.cleanup = undefined;
            if (!item.settled) {
              item.settled = true;
              item.outcome.resolve(result);
            }
          }
        } catch (error) {
          for (const item of batchItems) {
            item.cleanup?.();
            item.cleanup = undefined;
            if (!item.settled) {
              item.settled = true;
              item.outcome.reject(error);
            }
          }
        }
      })();

      inFlight.add(task);
      void task.finally(() => {
        inFlight.delete(task);
      });
    }

    const bucket: ActiveBucket = {
      canFit(encodedBytes) {
        return items.length === 0 || bodySize(items.length + 1, itemsEncodedBytes + encodedBytes) <= maxBytes;
      },
      async add(payload, encodedBytes, signal) {
        const observed = signal === undefined ? undefined : AbortSignal.any([signal]);
        const item: BufferedItem = {
          payload,
          encodedBytes,
          outcome: Promise.withResolvers<void | PublishResult>(),
          signal,
          observed,
          settled: false,
          cleanup: undefined,
        };
        if (observed !== undefined && signal !== undefined) {
          const onAbort = (): void => {
            if (item.settled || flushed) return;
            item.settled = true;
            const index = items.indexOf(item);
            if (index !== -1) {
              items.splice(index, 1);
              itemsEncodedBytes -= item.encodedBytes;
              pendingItems--;
            }
            item.outcome.reject(signal.reason);
            if (items.length === 0) detach();
          };
          item.cleanup = () => {
            observed.removeEventListener('abort', onAbort);
          };
          observed.addEventListener('abort', onAbort, { once: true });
        }
        items.push(item);
        itemsEncodedBytes += encodedBytes;
        pendingItems++;
        if (items.length >= maxItems || bodySize(items.length, itemsEncodedBytes) >= maxBytes) flush();
        else schedule();
        return item.outcome.promise;
      },
      flush,
    };
    buckets.set(key, bucket);
    return bucket;
  }

  function publish(
    topic: string,
    payload: string | ReadonlyBytes,
    given?: Readonly<CompactPublishOptions & { qos?: 0 }>,
  ): Promise<void>;
  function publish(
    topic: string,
    payload: string | ReadonlyBytes,
    given: Readonly<CompactPublishOptions & { qos: 1 | 2 }>,
  ): Promise<PublishResult>;
  function publish(
    topic: string,
    payload: string | ReadonlyBytes,
    given?: Readonly<CompactPublishOptions>,
  ): Promise<void | PublishResult>;
  async function publish(
    topic: string,
    payload: string | ReadonlyBytes,
    given?: Readonly<CompactPublishOptions>,
  ): Promise<void | PublishResult> {
    if (closed) throw new MqttError('ERR_MQTT_CLOSING', 'MQTT compact publisher is closed');
    if (!validateTopicName(topic)) throw invalid('Invalid MQTT publish topic');
    const rawQos: unknown = given?.qos;
    const qos = rawQos === undefined ? 0 : rawQos;
    if (qos !== 0 && qos !== 1 && qos !== 2) throw invalid('MQTT publish qos must be 0, 1 or 2');
    const rawWait: unknown = given?.wait;
    const wait = rawWait === undefined ? false : rawWait;
    if (typeof wait !== 'boolean') throw invalid('MQTT publish wait must be a boolean');
    const signal = given?.signal;
    if (signal !== undefined && !isAbortSignal(signal)) throw invalid('MQTT publish signal must be an AbortSignal');
    signal?.throwIfAborted();
    if (pendingItems >= maxPendingItems)
      throw new MqttError('ERR_MQTT_CAPACITY', 'Too many MQTT messages wait in the compact publisher');

    const bytes = encodeItemBytes(payload);
    const encodedBytes = variableByteIntegerSize(bytes.byteLength) + bytes.byteLength;
    const key = String(qos) + ':' + (wait ? '1' : '0') + ':' + topic;
    const orderKey = String(qos) + ':' + topic;

    let bucket = buckets.get(key);
    if (bucket !== undefined && !bucket.canFit(encodedBytes)) {
      bucket.flush();
      bucket = undefined;
    }
    bucket ??= openBucket(key, orderKey, topic, qos, wait);
    return bucket.add(bytes, encodedBytes, signal);
  }

  async function flush(): Promise<void> {
    for (const bucket of [...buckets.values()]) bucket.flush();
    await Promise.allSettled([...inFlight]);
  }

  async function close(): Promise<void> {
    if (closing === undefined) {
      closed = true;
      closing = flush();
    }
    await closing;
  }

  return { publish, flush, close };
}

/**
 * Wrap `handler` to unpack compact batch frames sent by `createCompactPublisher` (or `compressPayload(packBatch(...))`)
 * and deliver each original message in order. Enforces `maxDecompressedBytes` and `maxItems` before invoking `handler`.
 */
export function unpackMessages(handler: MessageHandler, options?: Readonly<UnpackMessagesOptions>): MessageHandler {
  if (typeof handler !== 'function') throw invalid('MQTT compact message handler must be a function');
  const maxDecompressedBytes = integerLimit(
    'maxDecompressedBytes',
    options?.maxDecompressedBytes ?? defaultMaxDecompressedBytes,
    1,
    maxVarint,
  );
  const maxItems = integerLimit('maxItems', options?.maxItems ?? maxBatchItems, 1, maxVarint);
  // Keep delivery strictly in arrival order even when QoS 0 or parallel(n) invokes the handler concurrently
  // while compressed batches finish inflating out of order.
  let deliveryTail: Promise<void> = Promise.resolve();

  const receive: MessageHandler = async (message) => {
    const previous = deliveryTail;
    const finished = Promise.withResolvers<void>();
    deliveryTail = finished.promise;
    try {
      const frame = message.payload;
      const length = ownByteLength(frame);
      if (length === 0) throw protocolError('Invalid MQTT compact frame: empty payload');
      const tag = frame[0];
      let body: ReadonlyBytes;
      if (tag === rawTag) {
        if (length - 1 > maxDecompressedBytes)
          throw new MqttError('ERR_MQTT_RECEIVE_LIMIT', 'MQTT compact payload exceeds maxDecompressedBytes');
        body = frame.subarray(1);
      } else if (tag === deflateRawTag) {
        body = await inflateRaw(frame.subarray(1), maxDecompressedBytes);
      } else {
        throw protocolError('Invalid MQTT compact frame tag');
      }
      const items = unpackBatch(body, { maxItems });
      await previous;
      const originalCorrelation = message.correlationData === undefined ? undefined : new Uint8Array(message.correlationData);
      for (const item of items) {
        const correlationData = originalCorrelation === undefined ? undefined : new Uint8Array(originalCorrelation);
        const unpacked: ReceivedMessage =
          message.qos === 0
            ? correlationData === undefined
              ? { ...message, payload: item }
              : { ...message, payload: item, correlationData }
            : message.qos === 1
              ? correlationData === undefined
                ? { ...message, payload: item }
                : { ...message, payload: item, correlationData }
              : correlationData === undefined
                ? { ...message, payload: item }
                : { ...message, payload: item, correlationData };
        await handler(unpacked);
      }
    } finally {
      finished.resolve();
    }
  };
  return receive;
}
