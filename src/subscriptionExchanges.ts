import { isSubscriptionReason, type SubscriptionAckKind } from './subscriptionReason.js';
import { PacketIdentifiers, type IdentifierLease } from './packetIdentifiers.js';
import { MqttError } from './mqttError.js';
import { maxMqttPacketBytes, oversizedPacket } from './publicationAdmission.js';
import { copyUserProperties } from './userProperties.js';
import { utf8Length } from './util/utf8.js';
import type { RouteChange } from './subscriptionRoutes.js';
import type { UserProperty } from './wireProperties.js';

export interface SubscriptionLimits {
  /** Maximum filters of `subscribe()`, `subscribeMany()` and `unsubscribe()` calls without an answer. Defaults to 32. */
  maxPendingSubscriptions?: number;
  /** Maximum sum of their wire sizes. Defaults to 1 MiB. */
  maxPendingSubscriptionBytes?: number;
}

export function resolveSubscriptionLimits(options: Readonly<SubscriptionLimits>) {
  const { maxPendingSubscriptions = 32, maxPendingSubscriptionBytes = 1024 * 1024 } = options;
  if (
    !Number.isSafeInteger(maxPendingSubscriptions) ||
    maxPendingSubscriptions <= 0 ||
    maxPendingSubscriptions > 65_535 ||
    !Number.isSafeInteger(maxPendingSubscriptionBytes) ||
    maxPendingSubscriptionBytes <= 0
  )
    throw new MqttError(
      'ERR_MQTT_INVALID_ARGUMENT',
      'MQTT subscription limits require 1 through 65535 entries and positive safe bytes',
    );
  return { maxPendingSubscriptions, maxPendingSubscriptionBytes };
}

interface Entry {
  bytes: number;
  /** The number of filters in the command and of reason codes in its acknowledgment. */
  filters: number;
  identifier: IdentifierLease;
  kind: SubscriptionAckKind;
  requestedQos: 0 | 1 | 2;
  accepted: boolean;
  /** Whether the write of the command started, so that the broker can have it. */
  written: boolean;
  /** The route change of each filter. Each is told right before the write and once the command settled. */
  changes: readonly (Readonly<RouteChange> | undefined)[];
  /**
   * Called with the reason codes of a valid acknowledgment, even when the write of the command never completes, or with
   * undefined when the command ended before its write started.
   */
  answered: ((reasonCodes: readonly number[] | undefined) => void) | undefined;
  resolve: (acknowledgment: Acknowledgment) => void;
  reject: (reason: Readonly<Error>) => void;
}

/** The bytes of a Subscription Identifier property, or 0 for the identifier 0, which means none. */
function identifierBytes(identifier: number): number {
  if (identifier === 0) return 0;
  return identifier < 128 ? 2 : identifier < 16_384 ? 3 : identifier < 2_097_152 ? 4 : 5;
}

type Metadata = Readonly<{ reasonString?: string; userProperties?: readonly UserProperty[] }>;
type Acknowledgment = Readonly<{ reasonCodes: readonly number[] }> & Metadata;
type Receipt = Readonly<{ cmd: SubscriptionAckKind; messageId?: number; granted: unknown }> & Metadata;

export class SubscriptionExchanges {
  private readonly limits: ReturnType<typeof resolveSubscriptionLimits>;
  private readonly entries = new Map<number, Entry>();
  private readonly identifiers: Pick<PacketIdentifiers, 'reserve'>;
  private bytes = 0;
  private filters = 0;
  private maximumPacketSize = maxMqttPacketBytes;
  private failure?: Error;

  constructor(options: Readonly<SubscriptionLimits>, identifiers: Pick<PacketIdentifiers, 'reserve'> = new PacketIdentifiers()) {
    this.limits = resolveSubscriptionLimits(options);
    this.identifiers = identifiers;
  }

  limitPacketSize(maximumPacketSize: number): void {
    this.maximumPacketSize = Math.min(maximumPacketSize, maxMqttPacketBytes);
  }

  /** `change` is the route change of the command. It settles, and `answered` runs, while the client reads the acknowledgment. */
  reserve(
    topic: string,
    kind: SubscriptionAckKind = 'suback',
    requestedQos: 0 | 1 | 2 = 0,
    change?: Readonly<RouteChange>,
    answered?: (reasonCode: number | undefined) => void,
  ) {
    return this.reserveMany(
      [topic],
      kind,
      requestedQos,
      change?.identifier ?? 0,
      [change],
      answered === undefined
        ? undefined
        : (reasonCodes) => {
            answered(reasonCodes?.[0]);
          },
    );
  }

  /**
   * One command for several filters with one Subscription Identifier, 0 for none. Each filter takes a place of
   * `maxPendingSubscriptions`, because the client keeps a route change for each until the command settles.
   */
  reserveMany(
    topics: readonly string[],
    kind: SubscriptionAckKind,
    requestedQos: 0 | 1 | 2,
    subscriptionIdentifier: number,
    changes: readonly (Readonly<RouteChange> | undefined)[],
    answered?: (reasonCodes: readonly number[] | undefined) => void,
  ) {
    if (this.failure) throw this.failure;
    // Packet Identifier and Property Length, then each filter with its length and, in a SUBSCRIBE, its options byte.
    // Validation has already established valid Unicode and the MQTT string limit of 65,535 bytes.
    let remaining = 3 + identifierBytes(subscriptionIdentifier);
    for (const topic of topics) remaining += (kind === 'suback' ? 3 : 2) + utf8Length(topic);
    let lengthBytes = 1;
    for (let value = remaining; value >= 128; value = Math.floor(value / 128)) lengthBytes++;
    const bytes = 1 + lengthBytes + remaining;
    if (bytes > this.maximumPacketSize) throw oversizedPacket();
    if (
      topics.length > this.limits.maxPendingSubscriptions - this.filters ||
      bytes > this.limits.maxPendingSubscriptionBytes - this.bytes
    )
      throw new MqttError('ERR_MQTT_CAPACITY', 'MQTT subscription capacity exceeded');
    const identifier = this.identifiers.reserve();
    const { messageId } = identifier;
    const { promise: acknowledged, resolve, reject } = Promise.withResolvers<Acknowledgment>();
    const entry: Entry = {
      bytes,
      filters: topics.length,
      identifier,
      kind,
      requestedQos,
      accepted: false,
      written: false,
      changes,
      answered,
      resolve,
      reject,
    };
    this.entries.set(messageId, entry);
    this.bytes += bytes;
    this.filters += entry.filters;
    return {
      messageId,
      acknowledged,
      release: () => {
        if (this.entries.get(messageId) !== entry) return;
        this.entries.delete(messageId);
        this.bytes -= entry.bytes;
        this.filters -= entry.filters;
        identifier.release();
        for (const change of entry.changes) change?.settle(false);
        if (!entry.written && !entry.accepted) entry.answered?.(undefined);
      },
    };
  }

  /** The write of the command starts. */
  sent(messageId: number): void {
    const entry = this.entries.get(messageId);
    if (entry === undefined) return;
    entry.written = true;
    for (const change of entry.changes) change?.sent();
  }

  accept(packet: Receipt): 0x81 | 0x82 | undefined {
    const { messageId, cmd: kind } = packet;
    if (messageId === undefined) return 0x81;
    if (!Number.isInteger(messageId) || messageId < 1 || messageId > 65_535) return 0x82;
    const entry = this.entries.get(messageId);
    if (!entry || entry.kind !== kind || entry.accepted) return undefined;
    entry.accepted = true;
    const { granted } = packet;
    if (!Array.isArray(granted) || granted.length === 0) return 0x81;
    if (granted.length !== entry.filters) return 0x82;
    const reasonCodes: number[] = [];
    for (let index = 0; index < entry.filters; index++) {
      const code: unknown = granted[index];
      if (typeof code !== 'number' || !Number.isInteger(code) || code < 0 || code > 255) return 0x81;
      if (!isSubscriptionReason(kind, code) || (kind === 'suback' && code <= 2 && code > entry.requestedQos)) return 0x82;
      reasonCodes.push(code);
    }
    entry.answered?.(reasonCodes);
    for (const [index, code] of reasonCodes.entries()) entry.changes[index]?.settle(code < 128);
    entry.resolve({
      reasonCodes,
      reasonString: packet.reasonString,
      // An UnsubscribeResult has no User Properties, so an UNSUBACK passes them on only for a refusal.
      userProperties:
        kind === 'suback' || reasonCodes.some((code) => code >= 128) ? copyUserProperties(packet.userProperties) : undefined,
    });
    return undefined;
  }

  retire(reason: Readonly<Error>): void {
    this.failure ??= reason;
    for (const entry of this.entries.values()) {
      entry.reject(this.failure);
      entry.identifier.release();
      for (const change of entry.changes) change?.settle(entry.written ? undefined : false);
      if (!entry.written && !entry.accepted) entry.answered?.(undefined);
    }
    this.entries.clear();
    this.bytes = 0;
    this.filters = 0;
  }
}
