import { isSubscriptionReason, type SubscriptionAckKind } from './subscriptionReason.js';
import { PacketIdentifiers, type IdentifierLease } from './packetIdentifiers.js';
import { MqttError } from './mqttError.js';
import { maxMqttPacketBytes, oversizedPacket } from './publicationAdmission.js';
import { copyUserProperties } from './userProperties.js';
import { utf8Length } from './util/utf8.js';
import type { RouteChange } from './subscriptionRoutes.js';
import type { UserProperty } from './wireProperties.js';

export interface SubscriptionLimits {
  /** Maximum `subscribe()` and `unsubscribe()` calls without an answer. Defaults to 32. */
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
  identifier: IdentifierLease;
  kind: SubscriptionAckKind;
  requestedQos: 0 | 1 | 2;
  expectedCount: number;
  accepted: boolean;
  /** Whether the write of the command started, so that the broker can have it. */
  written: boolean;
  /** The route changes of each filter in wire order. */
  changes: readonly (Readonly<RouteChange> | undefined)[] | undefined;
  /**
   * Called with the reason codes of a valid acknowledgment, even when the write of the command never completes, or with
   * undefined when the command ended before its write started.
   */
  answered: ((reasonCodes: readonly number[] | undefined) => void) | undefined;
  resolve: (acknowledgment: BatchAcknowledgment) => void;
  reject: (reason: Readonly<Error>) => void;
}

/** The bytes of a Subscription Identifier property, or 0 for the identifier 0, which means none. */
function identifierBytes(identifier: number): number {
  if (identifier === 0) return 0;
  return identifier < 128 ? 2 : identifier < 16_384 ? 3 : identifier < 2_097_152 ? 4 : 5;
}

type Metadata = Readonly<{ reasonString?: string; userProperties?: readonly UserProperty[] }>;
type Acknowledgment = Readonly<{ reasonCode: number }> & Metadata;
type BatchAcknowledgment = Readonly<{ reasonCodes: readonly number[] }> & Metadata;
type Receipt = Readonly<{ cmd: SubscriptionAckKind; messageId?: number; granted: unknown }> & Metadata;

export class SubscriptionExchanges {
  private readonly limits: ReturnType<typeof resolveSubscriptionLimits>;
  private readonly entries = new Map<number, Entry>();
  private readonly identifiers: Pick<PacketIdentifiers, 'reserve'>;
  private bytes = 0;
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
    const reservation = this.reserveMany(
      [topic],
      kind,
      requestedQos,
      change === undefined ? undefined : [change],
      answered === undefined
        ? undefined
        : (reasonCodes) => {
            answered(reasonCodes?.[0]);
          },
    );
    const acknowledged: Promise<Acknowledgment> = reservation.acknowledged.then(
      ({ reasonCodes, reasonString, userProperties }) => ({
        reasonCode: reasonCodes[0] ?? 0,
        reasonString,
        userProperties,
      }),
    );
    return { messageId: reservation.messageId, acknowledged, release: reservation.release };
  }

  /** Reserve capacity and a Packet Identifier for a single- or multi-filter SUBSCRIBE or UNSUBSCRIBE packet. */
  reserveMany(
    topics: readonly string[],
    kind: SubscriptionAckKind = 'suback',
    requestedQos: 0 | 1 | 2 = 0,
    changes?: readonly (Readonly<RouteChange> | undefined)[],
    answered?: (reasonCodes: readonly number[] | undefined) => void,
  ) {
    if (this.failure) throw this.failure;
    let subscriptionIdentifier = 0;
    if (changes !== undefined) {
      for (const change of changes) {
        if (change !== undefined && change.identifier !== 0) {
          subscriptionIdentifier = change.identifier;
          break;
        }
      }
    }
    // Validation has already established valid Unicode and the MQTT string limit of 65,535 bytes.
    const perTopic = kind === 'suback' ? 3 : 2;
    let remaining = 3 + identifierBytes(subscriptionIdentifier);
    for (const topic of topics) remaining += perTopic + utf8Length(topic);
    let lengthBytes = 1;
    for (let value = remaining; value >= 128; value = Math.floor(value / 128)) lengthBytes++;
    const bytes = 1 + lengthBytes + remaining;
    if (bytes > this.maximumPacketSize) throw oversizedPacket();
    if (this.entries.size >= this.limits.maxPendingSubscriptions || bytes > this.limits.maxPendingSubscriptionBytes - this.bytes)
      throw new MqttError('ERR_MQTT_CAPACITY', 'MQTT subscription capacity exceeded');
    const identifier = this.identifiers.reserve();
    const { messageId } = identifier;
    const { promise: acknowledged, resolve, reject } = Promise.withResolvers<BatchAcknowledgment>();
    const entry: Entry = {
      bytes,
      identifier,
      kind,
      requestedQos,
      expectedCount: topics.length,
      accepted: false,
      written: false,
      changes,
      answered,
      resolve,
      reject,
    };
    this.entries.set(messageId, entry);
    this.bytes += bytes;
    return {
      messageId,
      acknowledged,
      release: () => {
        if (this.entries.get(messageId) !== entry) return;
        this.entries.delete(messageId);
        this.bytes -= entry.bytes;
        identifier.release();
        if (entry.changes !== undefined) for (const change of entry.changes) change?.settle(false);
        if (!entry.written && !entry.accepted) entry.answered?.(undefined);
      },
    };
  }

  /** The write of the command starts. */
  sent(messageId: number): void {
    const entry = this.entries.get(messageId);
    if (entry === undefined) return;
    entry.written = true;
    if (entry.changes !== undefined) for (const change of entry.changes) change?.sent();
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
    if (granted.length !== entry.expectedCount) return 0x82;
    const reasonCodes: number[] = [];
    let refused = false;
    for (let index = 0; index < entry.expectedCount; index += 1) {
      const code: unknown = granted[index];
      if (typeof code !== 'number' || !Number.isInteger(code) || code < 0 || code > 255) return 0x81;
      if (!isSubscriptionReason(kind, code) || (kind === 'suback' && code <= 2 && code > entry.requestedQos)) return 0x82;
      if (code >= 128) refused = true;
      reasonCodes.push(code);
    }
    entry.answered?.(reasonCodes);
    if (entry.changes !== undefined) {
      for (let index = 0; index < reasonCodes.length; index += 1) {
        const code = reasonCodes[index];
        if (code !== undefined) entry.changes[index]?.settle(code < 128);
      }
    }
    entry.resolve({
      reasonCodes,
      reasonString: packet.reasonString,
      userProperties: kind === 'suback' || refused ? copyUserProperties(packet.userProperties) : undefined,
    });
    return undefined;
  }

  retire(reason: Readonly<Error>): void {
    this.failure ??= reason;
    for (const entry of this.entries.values()) {
      entry.reject(this.failure);
      entry.identifier.release();
      const outcome = entry.written ? undefined : false;
      if (entry.changes !== undefined) for (const change of entry.changes) change?.settle(outcome);
      if (!entry.written && !entry.accepted) entry.answered?.(undefined);
    }
    this.entries.clear();
    this.bytes = 0;
  }
}
