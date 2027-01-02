import type { NativeDrain } from './nativeDrain.js';
import { MqttError } from './mqttError.js';
import type { SessionStatus } from './session.js';
import { variableByteIntegerSize } from './util/bytes.js';
import { utf8Length } from './util/utf8.js';

export interface PublicationLimits {
  /** Maximum publications that are accepted and not finished. Defaults to 32. */
  maxPendingPublishes?: number;
  /** Maximum sum of their PUBLISH wire sizes. Defaults to 1 MiB. */
  maxPendingPublishBytes?: number;
  /** Maximum calls waiting for publication capacity. Defaults to 1,024. */
  maxWaitingPublishes?: number;
  /** Maximum sum of PUBLISH wire sizes waiting for publication capacity. Defaults to 1 MiB. */
  maxWaitingPublishBytes?: number;
}

export function resolvePublicationLimits(options: Readonly<PublicationLimits>) {
  const { maxPendingPublishes = 32, maxPendingPublishBytes = 1024 * 1024 } = options;
  const { maxWaitingPublishes = 1024, maxWaitingPublishBytes = 1024 * 1024 } = options;
  if (
    !Number.isSafeInteger(maxWaitingPublishes) ||
    maxWaitingPublishes <= 0 ||
    !Number.isSafeInteger(maxWaitingPublishBytes) ||
    maxWaitingPublishBytes <= 0 ||
    !Number.isSafeInteger(maxPendingPublishes) ||
    maxPendingPublishes <= 0 ||
    !Number.isSafeInteger(maxPendingPublishBytes) ||
    maxPendingPublishBytes <= 0
  ) {
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT publication limits must be positive safe integers');
  }
  return { maxPendingPublishes, maxPendingPublishBytes, maxWaitingPublishes, maxWaitingPublishBytes };
}

/** The largest packet MQTT can frame, with a four-byte Remaining Length of 268,435,455. */
export const maxMqttPacketBytes = 268_435_460;

/**
 * The size of a PUBLISH, from the UTF-8 length of its topic, the length of its payload and its property section with
 * that section's own length. QoS 1 and QoS 2 add the two-byte Packet Identifier.
 */
export function publishSize(topicBytes: number, payloadBytes: number, propertyBytes: number, qos: 0 | 1 | 2): number {
  const remaining = 2 + topicBytes + (qos === 0 ? 0 : 2) + propertyBytes + payloadBytes;
  return 1 + variableByteIntegerSize(remaining) + remaining;
}

/** Names the limit, so a caller knows which option to raise. */
export function capacityExceeded(limit: keyof PublicationLimits, hint = ''): MqttError {
  return new MqttError('ERR_MQTT_CAPACITY', 'MQTT publication exceeds ' + limit + hint);
}

/** No free place helps a publication that is larger than the whole byte limit. */
export function oversizedPublication(): MqttError {
  return new MqttError('ERR_MQTT_CAPACITY', 'MQTT publication alone exceeds maxPendingPublishBytes');
}

export function oversizedPacket(): MqttError {
  return new MqttError('ERR_MQTT_CAPACITY', 'MQTT packet exceeds the Maximum Packet Size');
}

/** What the size of a stored publication depends on. A missing `qos` means 1. */
interface StoredSize {
  readonly topic: string;
  readonly payloadBytes: number;
  readonly propertyBytes: number;
  readonly qos?: 1 | 2;
}

interface Waiting {
  ready: Promise<void>;
  claim: () => number | Waiting;
}

interface Waiter {
  previous: Waiter | undefined;
  next: Waiter | undefined;
  readonly size: number;
  wake: () => void;
  readonly detach: () => void;
}

export class PublicationAdmission {
  nativeDrain: Pick<NativeDrain, 'ready' | 'watch'> | undefined;
  #head?: Waiter;
  #tail?: Waiter;
  #waitingItems = 0;
  #waitingBytes = 0;
  #stopped?: Error;
  readonly limits: Readonly<ReturnType<typeof resolvePublicationLimits>>;
  #items = 0;
  #bytes = 0;
  #maximumPacketSize = maxMqttPacketBytes;

  constructor(options: Readonly<PublicationLimits>) {
    this.limits = resolvePublicationLimits(options);
  }

  /** The byte limit for pending publications. A larger publication can never be admitted. */
  get byteLimit(): number {
    return this.limits.maxPendingPublishBytes;
  }

  /** The largest packet the client may send: the broker's Maximum Packet Size, or the largest packet MQTT can frame. */
  get packetLimit(): number {
    return this.#maximumPacketSize;
  }

  get status(): Pick<SessionStatus['publishing'], 'pending' | 'pendingBytes' | 'waiting' | 'waitingBytes'> {
    return { pending: this.#items, pendingBytes: this.#bytes, waiting: this.#waitingItems, waitingBytes: this.#waitingBytes };
  }

  limitPacketSize(maximumPacketSize: number): void {
    this.#maximumPacketSize = Math.min(maximumPacketSize, maxMqttPacketBytes);
  }

  /**
   * `propertyBytes` is the encoded property section with its length. An empty section is one byte. A publication larger
   * than the packet limit rejects before the slot and byte checks, because no later retry can send it.
   */
  reserve(topicBytes: number, payloadBytes: number, propertyBytes: number): number;
  reserve(
    topicBytes: number,
    payloadBytes: number,
    propertyBytes: number,
    qos: 0 | 1 | 2,
    wait?: boolean,
    signal?: Readonly<AbortSignal>,
    // Only the outbox can place one head behind direct work with a full public wait queue.
    internal?: true,
  ): number | Waiting;
  reserve(
    topicBytes: number,
    payloadBytes: number,
    propertyBytes: number,
    qos: 0 | 1 | 2 = 0,
    wait = false,
    signal?: Readonly<AbortSignal>,
    internal?: true,
  ): number | Waiting {
    const size = publishSize(topicBytes, payloadBytes, propertyBytes, qos);
    if (size > this.#maximumPacketSize) throw oversizedPacket();
    const blocked = wait && this.nativeDrain?.ready(size) === false;
    if (this.#stopped) throw this.#stopped;
    if (wait) signal?.throwIfAborted();
    if (this.#head !== undefined || !this.#fits(size) || blocked) {
      if (size > this.byteLimit) throw oversizedPublication();
      if (!wait) throw this.#full(size, signal);
      return this.#queue(size, signal, internal);
    }
    return this.#admit(size);
  }

  /**
   * Counts a publication that a resumed session continues. It gets its place and bytes even when the limits have no room,
   * because the broker may already hold it. New publications then wait or reject until enough exchanges ended.
   */
  restore({ topic, payloadBytes, propertyBytes, qos = 1 }: Readonly<StoredSize>): number {
    return this.#admit(publishSize(utf8Length(topic), payloadBytes, propertyBytes, qos));
  }

  /** Return the slot and bytes of one admitted publication. */
  release(size: number): void {
    if (size <= 0) return;
    this.#items--;
    this.#bytes -= size;
    if (this.#head !== undefined) this.#wake();
  }

  stop(error: Readonly<Error>): void {
    this.#stopped ??= error;
    for (let waiter = this.#head; waiter !== undefined; waiter = waiter.next) {
      waiter.detach();
      waiter.wake();
    }
    this.nativeDrain?.watch(undefined);
    this.#head = undefined;
    this.#tail = undefined;
    this.#waitingItems = 0;
    this.#waitingBytes = 0;
  }

  #fits(size: number): boolean {
    return this.#items < this.limits.maxPendingPublishes && size <= this.byteLimit - this.#bytes;
  }

  /** The rejection of a call without `wait` that could take a place later. */
  #full(size: number, signal: Readonly<AbortSignal> | undefined): MqttError {
    const hint = this.#canWait(size, signal) ? '. Pass wait: true to wait for a place' : '';
    if (this.#items >= this.limits.maxPendingPublishes) return capacityExceeded('maxPendingPublishes', hint);
    if (!this.#fits(size)) return capacityExceeded('maxPendingPublishBytes', hint);
    return new MqttError('ERR_MQTT_CAPACITY', 'Earlier MQTT publications are waiting' + hint);
  }

  #canWait(size: number, signal: Readonly<AbortSignal> | undefined): boolean {
    try {
      // Throws for a size that the transport can never write. It reads a getter of the transport, which can publish,
      // abort the signal or end the session, so the other checks come afterwards.
      this.nativeDrain?.ready(size);
    } catch {
      return false;
    }
    if (this.#stopped !== undefined || signal?.aborted === true) return false;
    const { maxWaitingPublishes, maxWaitingPublishBytes } = this.limits;
    return this.#waitingItems < maxWaitingPublishes && size <= maxWaitingPublishBytes - this.#waitingBytes;
  }

  #queue(size: number, signal: Readonly<AbortSignal> | undefined, internal = false) {
    if (!internal) {
      if (this.#waitingItems >= this.limits.maxWaitingPublishes) throw capacityExceeded('maxWaitingPublishes');
      if (size > this.limits.maxWaitingPublishBytes - this.#waitingBytes) throw capacityExceeded('maxWaitingPublishBytes');
    }
    let cancellation: AbortSignal | undefined;
    const { promise, resolve } = Promise.withResolvers<void>();
    let cancelled = false;
    // A linked queue keeps both the head lookup and an abort anywhere in the queue constant in cost.
    const remove = () => {
      if (waiter.previous === undefined) this.#head = waiter.next;
      else waiter.previous.next = waiter.next;
      if (waiter.next === undefined) this.#tail = waiter.previous;
      else waiter.next.previous = waiter.previous;
      waiter.previous = undefined;
      waiter.next = undefined;
      this.#waitingItems--;
      this.#waitingBytes -= size;
      waiter.detach();
      this.#wake();
    };
    const ended = () => cancelled || this.#stopped !== undefined;
    const cancel = () => {
      if (ended()) return;
      cancelled = true;
      remove();
      waiter.wake();
    };
    const waiter: Waiter = {
      previous: this.#tail,
      next: undefined,
      size,
      wake: resolve,
      detach: () => cancellation?.removeEventListener('abort', cancel),
    };
    if (this.#tail === undefined) this.#head = waiter;
    else this.#tail.next = waiter;
    this.#tail = waiter;
    this.#waitingItems++;
    this.#waitingBytes += size;
    if (signal !== undefined) {
      // Signal registration can end the session. Link the waiter first so stop can find it.
      try {
        cancellation = AbortSignal.any([signal]);
        cancellation.addEventListener('abort', cancel, { once: true });
      } catch (reason) {
        if (ended()) waiter.detach();
        else remove();
        throw this.#stopped ?? reason;
      }
      if (ended()) waiter.detach();
      else if (cancellation.aborted) cancel();
    }
    if (this.#head === waiter) this.#wake();
    const check = () => {
      if (cancelled) cancellation?.throwIfAborted();
      if (this.#stopped) throw this.#stopped;
    };
    const request: Waiting = {
      ready: promise,
      // Keep the head in the queue until publish resumes. Another call cannot take its place in between.
      claim: () => {
        check();
        // A control write can use the bytes between the notification and this turn.
        let blocked: boolean;
        try {
          blocked = this.nativeDrain?.ready(size) === false;
        } catch (reason) {
          check();
          remove();
          throw reason;
        }
        // A custom writer's counter can call user code that aborted or closed the session.
        check();
        if (blocked) {
          const next = Promise.withResolvers<void>();
          waiter.wake = next.resolve;
          request.ready = next.promise;
          this.nativeDrain?.watch(this.#onDrain);
          return request;
        }
        const release = this.#admit(size);
        remove();
        return release;
      },
    };
    return request;
  }

  readonly #onDrain = (): void => {
    this.#wake();
  };

  #wake(): void {
    const head = this.#head;
    if (head === undefined || !this.#fits(head.size)) {
      this.nativeDrain?.watch(undefined);
      return;
    }
    head.wake();
  }

  #admit(size: number): number {
    this.#items++;
    this.#bytes += size;
    return size;
  }
}
