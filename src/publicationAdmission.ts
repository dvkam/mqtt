import { MqttError } from './mqttError.js';
import { utf8Length } from './util/utf8.js';

export interface PublicationLimits {
  maxPendingPublishes?: number;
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
    throw new RangeError('MQTT publication limits must be positive safe integers');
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
  let lengthBytes = 1;
  for (let value = remaining; value >= 128; value = Math.floor(value / 128)) lengthBytes++;
  return 1 + lengthBytes + remaining;
}

export function capacityExceeded(): MqttError {
  return new MqttError('ERR_MQTT_CAPACITY', 'MQTT publication capacity exceeded');
}

export function oversizedPacket(): MqttError {
  return new MqttError('ERR_MQTT_CAPACITY', 'MQTT packet exceeds the Maximum Packet Size');
}

interface Waiter {
  readonly size: number;
  readonly wake: () => void;
  readonly detach: () => void;
}

export class PublicationAdmission {
  private waiters?: Set<Waiter>;
  private waitingBytes = 0;
  private stopped?: Error;
  private readonly limits: ReturnType<typeof resolvePublicationLimits>;
  private items = 0;
  private bytes = 0;
  private maximumPacketSize = maxMqttPacketBytes;

  constructor(options: Readonly<PublicationLimits>) {
    this.limits = resolvePublicationLimits(options);
  }

  /** The byte limit for pending publications. A larger publication can never be admitted. */
  get byteLimit(): number {
    return this.limits.maxPendingPublishBytes;
  }

  /** The largest packet the client may send: the broker's Maximum Packet Size, or the largest packet MQTT can frame. */
  get packetLimit(): number {
    return this.maximumPacketSize;
  }

  limitPacketSize(maximumPacketSize: number): void {
    this.maximumPacketSize = Math.min(maximumPacketSize, maxMqttPacketBytes);
  }

  /**
   * `propertyBytes` is the encoded property section with its length. An empty section is one byte. A publication larger
   * than the packet limit rejects before the slot and byte checks, because no later retry can send it.
   */
  reserve(
    topic: string,
    payloadBytes: number,
    propertyBytes: number,
    qos: 0 | 1 | 2 = 0,
    wait = false,
    signal?: Readonly<AbortSignal>,
  ): (() => void) | { ready: Promise<void>; claim: () => () => void } {
    const size = publishSize(utf8Length(topic, this.maximumPacketSize), payloadBytes, propertyBytes, qos);
    if (size > this.maximumPacketSize) throw oversizedPacket();
    if (this.stopped) throw this.stopped;
    if (this.waiters !== undefined || !this.fits(size)) {
      if (!wait || size > this.byteLimit) throw capacityExceeded();
      return this.queue(size, signal);
    }
    return this.admit(size);
  }

  stop(error: Readonly<Error>): void {
    this.stopped ??= error;
    for (const waiter of this.waiters ?? []) {
      waiter.detach();
      waiter.wake();
    }
    this.waiters = undefined;
    this.waitingBytes = 0;
  }

  private fits(size: number): boolean {
    return this.items < this.limits.maxPendingPublishes && size <= this.byteLimit - this.bytes;
  }

  private queue(size: number, signal: Readonly<AbortSignal> | undefined) {
    if (
      (this.waiters?.size ?? 0) >= this.limits.maxWaitingPublishes ||
      size > this.limits.maxWaitingPublishBytes - this.waitingBytes
    )
      throw capacityExceeded();
    const cancellation = signal === undefined ? undefined : AbortSignal.any([signal]);
    const { promise, resolve } = Promise.withResolvers<void>();
    let cancelled = false;
    const cancel = () => {
      cancelled = true;
      this.remove(waiter);
      resolve();
    };
    const waiter: Waiter = { size, wake: resolve, detach: () => cancellation?.removeEventListener('abort', cancel) };
    cancellation?.addEventListener('abort', cancel, { once: true });
    (this.waiters ??= new Set()).add(waiter);
    this.waitingBytes += size;
    if (cancellation?.aborted === true) cancel();
    return {
      ready: promise,
      // Keep the head in the queue until publish resumes. Another call cannot take its place in between.
      claim: () => {
        if (cancelled) cancellation?.throwIfAborted();
        if (this.stopped) throw this.stopped;
        const release = this.admit(size);
        this.remove(waiter);
        return release;
      },
    };
  }

  private remove(waiter: Readonly<Waiter>): void {
    if (this.waiters?.delete(waiter) !== true) return;
    this.waitingBytes -= waiter.size;
    waiter.detach();
    this.wake();
  }

  private wake(): void {
    const head = this.waiters?.values().next().value;
    if (head === undefined) this.waiters = undefined;
    else if (this.fits(head.size)) head.wake();
  }

  private admit(size: number): () => void {
    this.items++;
    this.bytes += size;
    let released = false;
    return () => {
      if (released) return;
      released = true;
      this.items--;
      this.bytes -= size;
      if (this.waiters !== undefined) this.wake();
    };
  }
}
