import { ProtocolInputError } from './protocolInputError.js';
import type { ReadonlyBytes } from './util/bytes.js';

/** One User Property of MQTT 5. A packet can have the same key several times. */
export type UserProperty = readonly [key: string, value: string];

/** The property fields of a decoded packet. A property the sender left out is an absent key. */
export interface DecodedProperties {
  userProperties?: UserProperty[];
  assignedClientIdentifier?: string;
  topicAlias?: number;
  receiveMaximum?: number;
  maximumQoS?: 0 | 1;
  topicAliasMaximum?: number;
  reasonString?: string;
  payloadFormatIndicator?: 0 | 1;
  messageExpiryInterval?: number;
  contentType?: string;
  responseTopic?: string;
  correlationData?: Uint8Array;
  delayInterval?: number;
  subscriptionIdentifiers?: number[];
  subscriptionIdentifier?: number;
  sessionExpiryInterval?: number;
  serverKeepAlive?: number;
  authenticationMethod?: string;
  authenticationData?: Uint8Array;
  responseInformation?: string;
  serverReference?: string;
  retainAvailable?: boolean;
  maximumPacketSize?: number;
  wildcardSubscriptionAvailable?: boolean;
  subscriptionIdentifiersAvailable?: boolean;
  sharedSubscriptionAvailable?: boolean;
}

/** Each packet that carries a property section. The uppercase name appears in error messages. */
const kConnect = 1;
const kConnack = 2;
const kPublish = 4;
const kPuback = 8;
const kPubrec = 16;
const kPubrel = 32;
const kPubcomp = 64;
const kSubscribe = 128;
const kSuback = 256;
const kUnsubscribe = 512;
const kUnsuback = 1024;
const kDisconnect = 2048;
const kWill = 4096;
const kAuth = 8192;

const kinds = {
  connect: kConnect,
  connack: kConnack,
  publish: kPublish,
  puback: kPuback,
  pubrec: kPubrec,
  pubrel: kPubrel,
  pubcomp: kPubcomp,
  subscribe: kSubscribe,
  suback: kSuback,
  unsubscribe: kUnsubscribe,
  unsuback: kUnsuback,
  disconnect: kDisconnect,
  will: kWill,
  auth: kAuth,
} as const;
export type PropertyKind = keyof typeof kinds;

/** A packet with a payload after its properties. Any other packet must end where its Property Length ends. */
const withPayload = kConnect | kPublish | kSubscribe | kSuback | kUnsubscribe | kUnsuback | kWill;
const acknowledgments = kPuback | kPubrec | kPubrel | kPubcomp | kSuback | kUnsuback;
const everyKind = withPayload | acknowledgments | kConnack | kDisconnect | kAuth;

/** The packets MQTT 5 section 2.2.2.2 assigns each property identifier to, within this codec's profile. */
const assignedKinds: Readonly<Record<number, number>> = {
  0x01: kPublish | kWill,
  0x02: kPublish | kWill,
  0x03: kPublish | kWill,
  0x08: kPublish | kWill,
  0x09: kPublish | kWill,
  0x0b: kPublish | kSubscribe,
  0x11: kConnect | kConnack,
  0x12: kConnack,
  0x13: kConnack,
  0x15: kConnect | kConnack | kAuth,
  0x16: kConnect | kConnack | kAuth,
  0x18: kWill,
  0x1a: kConnack,
  0x1c: kConnack | kDisconnect,
  0x1f: kConnack | kDisconnect | kAuth | acknowledgments,
  0x21: kConnect | kConnack,
  0x22: kConnack,
  0x23: kPublish,
  0x24: kConnack,
  0x25: kConnack,
  0x26: everyKind,
  0x27: kConnect | kConnack,
  0x28: kConnack,
  0x29: kConnack,
  0x2a: kConnack,
};

const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
/** Longer ASCII strings decode faster through TextDecoder than through a code buffer. */
const asciiFastPathBytes = 64;
/** Reused packed buffers per length so ASCII topic strings allocate one flat string with no ConsString chain. */
const asciiCodeBuffers: (number[] | undefined)[] = [];
const emptyProperties: Readonly<DecodedProperties> = {};

/**
 * Decode an MQTT UTF-8 string (MQTT 5 section 1.5.4) from `bytes[start..end)`.
 * Returns undefined for ill-formed UTF-8 or U+0000. It never throws.
 */
export function decodeUtf8(bytes: ReadonlyBytes, start: number, end: number): string | undefined {
  const length = end - start;
  if (length >= 0 && length <= asciiFastPathBytes) {
    const codes = (asciiCodeBuffers[length] ??= []);
    let index = 0;
    for (; index < length; index++) {
      const byte = bytes[start + index];
      // A byte view yields undefined only past its end, which is no text. In well-formed UTF-8 a zero byte is always U+0000.
      if (byte === undefined || byte === 0) return undefined;
      if (byte > 127) break;
      codes[index] = byte;
    }
    if (index === length) return String.fromCharCode(...codes);
  }
  let text: string;
  try {
    text = decoder.decode(bytes.subarray(start, end));
  } catch {
    return undefined;
  }
  return text.includes('\u0000') ? undefined : text;
}

/** An empty Response Topic or one with a wildcard is a protocol error (MQTT 5 section 3.3.2.3.5). */
export function responseTopic(value: string): string {
  if (value.length === 0 || value.includes('+') || value.includes('#'))
    throw new ProtocolInputError('Invalid MQTT Response Topic', 0x82);
  return value;
}

/** Reads one property section by index, so a scalar costs no allocation. */
class Section {
  offset: number;
  end: number;
  private readonly bytes: Uint8Array;
  private readonly name: string;

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. The decoder returns views of these bytes as the payload, password, Will payload, Correlation Data and Authentication Data that the application owns and may write, so a read-only type would be false, and a true one needs a copy of every such field. test/bench/payload-view.ts measures about 15 ns and 128 bytes more for a 16-byte field and more than 1 microsecond for a 256-byte field (docs/measurements.md).
  constructor(bytes: Uint8Array, offset: number, name: string) {
    this.bytes = bytes;
    this.offset = offset;
    this.end = bytes.length;
    this.name = name;
  }

  private need(size: number): void {
    if (this.offset + size > this.end) throw new ProtocolInputError('Truncated MQTT ' + this.name + ' property', 0x81);
  }

  byte(): number {
    this.need(1);
    const value = this.bytes[this.offset];
    // need(1) proved that offset is before end, and end never exceeds the length of bytes. A byte view yields undefined only past its end.
    if (value === undefined) throw new ProtocolInputError('Truncated MQTT ' + this.name + ' property', 0x81);
    this.offset++;
    return value;
  }

  flag(): 0 | 1 {
    const value = this.byte();
    if (value !== 0 && value !== 1) throw new ProtocolInputError('Invalid MQTT property value', 0x82);
    return value;
  }

  uint16(): number {
    this.need(2);
    const high = this.bytes[this.offset];
    const low = this.bytes[this.offset + 1];
    // need(2) proved that both offsets are before end, and end never exceeds the length of bytes. A byte view yields undefined only past its end.
    if (high === undefined || low === undefined) throw new ProtocolInputError('Truncated MQTT ' + this.name + ' property', 0x81);
    this.offset += 2;
    return high * 256 + low;
  }

  uint32(): number {
    return this.uint16() * 65_536 + this.uint16();
  }

  variable(): number {
    let value = 0;
    for (let shift = 0; shift <= 21; shift += 7) {
      const digit = this.byte();
      if (digit < 128) {
        if (shift > 0 && digit === 0) throw new ProtocolInputError('Non-canonical MQTT ' + this.name + ' property integer', 0x81);
        return value + (digit << shift);
      }
      value += (digit & 127) << shift;
    }
    throw new ProtocolInputError('Malformed MQTT ' + this.name + ' property integer', 0x81);
  }

  /** A view of the packet's bytes. It has the type of the input, so the Node decoder gets views of its own allocation. */
  binary(): Uint8Array {
    const size = this.uint16();
    this.need(size);
    const value = this.bytes.subarray(this.offset, this.offset + size);
    this.offset += size;
    return value;
  }

  string(): string {
    const size = this.uint16();
    this.need(size);
    const value = decodeUtf8(this.bytes, this.offset, this.offset + size);
    if (value === undefined) throw new ProtocolInputError('Invalid MQTT ' + this.name + ' property UTF-8', 0x81);
    this.offset += size;
    return value;
  }

  nonzero(value: number): number {
    if (value < 1) throw new ProtocolInputError('Invalid zero MQTT property value', 0x82);
    return value;
  }

  duplicate(): Error {
    return new ProtocolInputError('Duplicate MQTT ' + this.name + ' property', 0x82);
  }
}

function checkOnce(section: Readonly<Section>, existing: unknown): void {
  if (existing !== undefined) throw section.duplicate();
}

export type PropertySection = Readonly<{ properties: Readonly<DecodedProperties>; end: number }>;

/**
 * Read the Property Length at `start` and the properties after it. `bytes.length` is the end of the packet.
 * `end` is the offset after the section. Every rule of MQTT 5 section 2.2.2 for this profile is checked here, once,
 * for the Node and the browser decoder.
 */
// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. The decoder returns views of these bytes as the payload, password, Will payload, Correlation Data and Authentication Data that the application owns and may write, so a read-only type would be false, and a true one needs a copy of every such field. test/bench/payload-view.ts measures about 15 ns and 128 bytes more for a 16-byte field and more than 1 microsecond for a 256-byte field (docs/measurements.md).
export function readProperties(bytes: Uint8Array, start: number, kind: PropertyKind): PropertySection {
  const bit = kinds[kind];
  const next = start + 1;
  if (bytes[start] === 0 && next <= bytes.length && ((withPayload & bit) !== 0 || next === bytes.length))
    return { properties: emptyProperties, end: next };
  const name = kind.toUpperCase();
  const section = new Section(bytes, start, name);
  const length = section.variable();
  const end = section.offset + length;
  if (end > bytes.length || ((withPayload & bit) === 0 && end !== bytes.length))
    throw new ProtocolInputError('Invalid MQTT ' + name + ' property length', 0x81);
  section.end = end;
  const properties: DecodedProperties = {};
  while (section.offset < end) {
    const identifier = section.variable();
    if (((assignedKinds[identifier] ?? 0) & bit) === 0) {
      // Table 2-4 permits Session Expiry Interval on DISCONNECT, but MQTT-3.14.2-2 forbids it from the broker.
      const code = identifier === 0x11 && kind === 'disconnect' ? 0x82 : 0x81;
      throw new ProtocolInputError('Invalid MQTT ' + name + ' property identifier', code);
    }
    switch (identifier) {
      case 0x01:
        checkOnce(section, properties.payloadFormatIndicator);
        properties.payloadFormatIndicator = section.flag();
        break;
      case 0x02:
        checkOnce(section, properties.messageExpiryInterval);
        properties.messageExpiryInterval = section.uint32();
        break;
      case 0x03:
        checkOnce(section, properties.contentType);
        properties.contentType = section.string();
        break;
      case 0x08:
        checkOnce(section, properties.responseTopic);
        properties.responseTopic = responseTopic(section.string());
        break;
      case 0x09:
        checkOnce(section, properties.correlationData);
        properties.correlationData = section.binary();
        break;
      case 0x0b:
        if (bit === kSubscribe) {
          // SUBSCRIBE carries one identifier, and PUBLISH one for each matching subscription.
          checkOnce(section, properties.subscriptionIdentifier);
          properties.subscriptionIdentifier = section.nonzero(section.variable());
          break;
        }
        (properties.subscriptionIdentifiers ??= []).push(section.nonzero(section.variable()));
        break;
      case 0x11:
        checkOnce(section, properties.sessionExpiryInterval);
        properties.sessionExpiryInterval = section.uint32();
        break;
      case 0x12:
        checkOnce(section, properties.assignedClientIdentifier);
        properties.assignedClientIdentifier = section.string();
        break;
      case 0x13:
        checkOnce(section, properties.serverKeepAlive);
        properties.serverKeepAlive = section.uint16();
        break;
      case 0x15:
        checkOnce(section, properties.authenticationMethod);
        properties.authenticationMethod = section.string();
        break;
      case 0x16:
        checkOnce(section, properties.authenticationData);
        properties.authenticationData = section.binary();
        break;
      case 0x18:
        checkOnce(section, properties.delayInterval);
        properties.delayInterval = section.uint32();
        break;
      case 0x1a:
        checkOnce(section, properties.responseInformation);
        properties.responseInformation = section.string();
        break;
      case 0x1c:
        checkOnce(section, properties.serverReference);
        properties.serverReference = section.string();
        break;
      case 0x1f:
        checkOnce(section, properties.reasonString);
        properties.reasonString = section.string();
        break;
      case 0x21:
        checkOnce(section, properties.receiveMaximum);
        properties.receiveMaximum = section.nonzero(section.uint16());
        break;
      case 0x22:
        checkOnce(section, properties.topicAliasMaximum);
        properties.topicAliasMaximum = section.uint16();
        break;
      case 0x23: {
        if (properties.topicAlias !== undefined) throw new ProtocolInputError('Duplicate MQTT Topic Alias property', 0x82);
        const alias = section.uint16();
        if (alias < 1) throw new ProtocolInputError('Invalid MQTT Topic Alias', 0x94);
        properties.topicAlias = alias;
        break;
      }
      case 0x24:
        checkOnce(section, properties.maximumQoS);
        properties.maximumQoS = section.flag();
        break;
      case 0x25:
        checkOnce(section, properties.retainAvailable);
        properties.retainAvailable = section.flag() === 1;
        break;
      case 0x26: {
        const key = section.string();
        (properties.userProperties ??= []).push([key, section.string()]);
        break;
      }
      case 0x27:
        checkOnce(section, properties.maximumPacketSize);
        properties.maximumPacketSize = section.nonzero(section.uint32());
        break;
      case 0x28:
        checkOnce(section, properties.wildcardSubscriptionAvailable);
        properties.wildcardSubscriptionAvailable = section.flag() === 1;
        break;
      case 0x29:
        checkOnce(section, properties.subscriptionIdentifiersAvailable);
        properties.subscriptionIdentifiersAvailable = section.flag() === 1;
        break;
      case 0x2a:
        checkOnce(section, properties.sharedSubscriptionAvailable);
        properties.sharedSubscriptionAvailable = section.flag() === 1;
        break;
      default:
        // assignedKinds lists exactly the identifiers handled above.
        throw new ProtocolInputError('Invalid MQTT ' + name + ' property identifier', 0x81);
    }
  }
  return { properties, end };
}
