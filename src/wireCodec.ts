import { validateInboundTopic } from './inboundTopic.js';
import { ProtocolInputError } from './protocolInputError.js';
import { isSubscriptionReason } from './subscriptionReason.js';
import { subscriptionFlagsProblem } from './subscriptionFlags.js';
import { isAcknowledgmentReason } from './pubackReason.js';
import { captureWill, validateWillPayload, type WillMessage } from './will.js';
import { isBytes, ownByteLength, variableByteIntegerSize, type ReadonlyBytes, type ReadonlyDeep } from './util/bytes.js';
import { loneSurrogate, utf8Length } from './util/utf8.js';
import {
  decodeUtf8,
  readProperties,
  responseTopic,
  type DecodedProperties,
  type PropertyKind,
  type UserProperty,
} from './wireProperties.js';

export type { UserProperty } from './wireProperties.js';
interface Properties {
  userProperties?: readonly UserProperty[];
}

type PublishFields = Properties & {
  cmd: 'publish';
  topic: string;
  payload: Uint8Array;
  retain?: boolean;
  payloadFormatIndicator?: 0 | 1;
  messageExpiryInterval?: number;
  contentType?: string;
  responseTopic?: string;
  correlationData?: Uint8Array;
  subscriptionIdentifiers?: readonly number[];
};

/** PUBACK, and the three packets that follow a QoS 2 PUBLISH. They share one layout. */
type Acknowledgment<Command extends string> = Properties & {
  cmd: Command;
  messageId: number;
  reasonCode: number;
  reasonString?: string;
};

export type AuthPacket = Properties & {
  cmd: 'auth';
  authenticationMethod: string;
  authenticationData?: Uint8Array;
  reasonString?: string;
} & ({ reasonCode: 0 } | { reasonCode: 0x18 } | { reasonCode: 0x19 });

export type WirePacket =
  | AuthPacket
  | (Properties & {
      cmd: 'connect';
      clientId: string;
      cleanStart?: boolean;
      keepAlive?: number;
      receiveMaximum?: number;
      maximumPacketSize?: number;
      sessionExpiryInterval?: number;
      authenticationMethod?: string;
      authenticationData?: Uint8Array;
      username?: string;
      password?: Uint8Array;
      will?: WillMessage;
    })
  | (Properties & {
      cmd: 'connack';
      sessionPresent: boolean;
      reasonCode: number;
      receiveMaximum?: number;
      maximumQoS?: 0 | 1;
      topicAliasMaximum?: number;
      assignedClientIdentifier?: string;
      sessionExpiryInterval?: number;
      serverKeepAlive?: number;
      authenticationMethod?: string;
      authenticationData?: Uint8Array;
      responseInformation?: string;
      serverReference?: string;
      reasonString?: string;
      retainAvailable?: boolean;
      maximumPacketSize?: number;
      wildcardSubscriptionAvailable?: boolean;
      subscriptionIdentifiersAvailable?: boolean;
      sharedSubscriptionAvailable?: boolean;
    })
  | (PublishFields & ({ qos?: 0; messageId?: never; dup?: never } | { qos: 1 | 2; messageId: number; dup?: boolean }))
  | Acknowledgment<'puback'>
  | Acknowledgment<'pubrec'>
  | Acknowledgment<'pubrel'>
  | Acknowledgment<'pubcomp'>
  | (Properties & {
      cmd: 'subscribe';
      messageId: number;
      topics: readonly string[];
      /** `qos`, `noLocal`, `retainAsPublished` and `retainHandling` apply to every filter in `topics`. */
      qos?: 0 | 1 | 2;
      noLocal?: boolean;
      retainAsPublished?: boolean;
      retainHandling?: 0 | 1 | 2;
      /** From 1 to 268,435,455. The broker adds it to every PUBLISH it sends for these filters. */
      subscriptionIdentifier?: number;
    })
  | (Properties & {
      cmd: 'suback';
      messageId: number;
      granted: readonly number[];
      reasonString?: string;
    })
  | (Properties & { cmd: 'unsubscribe'; messageId: number; topics: readonly string[] })
  | (Properties & {
      cmd: 'unsuback';
      messageId: number;
      granted: readonly number[];
      reasonString?: string;
    })
  | (Properties & { cmd: 'disconnect'; reasonCode?: number; reasonString?: string; serverReference?: string })
  | { cmd: 'pingreq' }
  | { cmd: 'pingresp' };

/**
 * A broker packet as `decodeFramedPacket` returns it for the clients. It adds the Topic Alias for the client's
 * input policy. The public `durable-mqtt/codec` entry does not export it.
 */
export type FramedPacket =
  | Exclude<WirePacket, { cmd: 'publish' }>
  | (Extract<WirePacket, { cmd: 'publish' }> & { topicAlias?: number });

/** The packets only a client sends. A broker that sends one breaks the direction rule in MQTT 5 section 2.1.2. */
export const clientOnlyCommands = [
  'connect',
  'subscribe',
  'unsubscribe',
  'pingreq',
] as const satisfies readonly WirePacket['cmd'][];

/** The packets only a broker sends. */
export const brokerOnlyCommands = ['connack', 'suback', 'unsuback', 'pingresp'] as const satisfies readonly WirePacket['cmd'][];

/** Every packet a client may write. `encodePacket` accepts each member. */
export type ClientPacket = Exclude<WirePacket, { cmd: (typeof brokerOnlyCommands)[number] } | { cmd: 'auth'; reasonCode: 0 }>;

/** Every packet a broker may send inside the public codec profile. */
export type BrokerPacket = Exclude<WirePacket, { cmd: (typeof clientOnlyCommands)[number] } | { cmd: 'auth'; reasonCode: 0x19 }>;

const encoder = new TextEncoder();
const connackCodes = new Set([
  0, 128, 129, 130, 131, 132, 133, 134, 135, 136, 137, 138, 140, 144, 149, 151, 153, 154, 155, 156, 157, 159,
]);
// MQTT 5 section 3.14.2.1. Zero is the normal disconnection and is encoded without a reason byte.
const disconnectReasons = new Set([
  0x04, 0x80, 0x81, 0x82, 0x83, 0x87, 0x89, 0x8b, 0x8d, 0x8e, 0x8f, 0x90, 0x93, 0x94, 0x95, 0x96, 0x97, 0x98, 0x99, 0x9a, 0x9b,
  0x9c, 0x9d, 0x9e, 0x9f, 0xa0, 0xa1, 0xa2,
]);
const acknowledgmentFields = ['cmd', 'messageId', 'reasonCode', 'reasonString', 'userProperties'];
const connackFields = [
  'cmd',
  'sessionPresent',
  'reasonCode',
  'receiveMaximum',
  'maximumQoS',
  'topicAliasMaximum',
  'assignedClientIdentifier',
  'sessionExpiryInterval',
  'serverKeepAlive',
  'authenticationMethod',
  'authenticationData',
  'responseInformation',
  'serverReference',
  'reasonString',
  'retainAvailable',
  'maximumPacketSize',
  'wildcardSubscriptionAvailable',
  'subscriptionIdentifiersAvailable',
  'sharedSubscriptionAvailable',
  'userProperties',
];
const brokerFields: Partial<Record<string, readonly string[]>> = {
  suback: ['cmd', 'messageId', 'granted', 'reasonString', 'userProperties'],
  unsuback: ['cmd', 'messageId', 'granted', 'reasonString', 'userProperties'],
  pingresp: ['cmd'],
};
const packetFields: Partial<Record<string, readonly string[]>> = {
  auth: ['cmd', 'reasonCode', 'authenticationMethod', 'authenticationData', 'reasonString', 'userProperties'],
  connect: [
    'cmd',
    'clientId',
    'cleanStart',
    'keepAlive',
    'receiveMaximum',
    'maximumPacketSize',
    'sessionExpiryInterval',
    'authenticationMethod',
    'authenticationData',
    'username',
    'password',
    'userProperties',
    'will',
  ],
  publish: [
    'cmd',
    'topic',
    'payload',
    'retain',
    'userProperties',
    'qos',
    'messageId',
    'dup',
    'payloadFormatIndicator',
    'messageExpiryInterval',
    'contentType',
    'responseTopic',
    'correlationData',
    'subscriptionIdentifiers',
  ],
  puback: acknowledgmentFields,
  pubrec: acknowledgmentFields,
  pubrel: acknowledgmentFields,
  pubcomp: acknowledgmentFields,
  subscribe: [
    'cmd',
    'messageId',
    'topics',
    'qos',
    'noLocal',
    'retainAsPublished',
    'retainHandling',
    'subscriptionIdentifier',
    'userProperties',
  ],
  unsubscribe: ['cmd', 'messageId', 'topics', 'userProperties'],
  pingreq: ['cmd'],
  disconnect: ['cmd', 'reasonCode', 'reasonString', 'serverReference', 'userProperties'],
};

function integer(value: number, maximum: number, minimum = 0): number {
  if (!Number.isInteger(value) || value < minimum || value > maximum) throw new RangeError('MQTT integer out of range');
  return value;
}

function uint16(value: number): Uint8Array<ArrayBuffer> {
  integer(value, 65_535);
  return Uint8Array.of(value >> 8, value & 255);
}

function uint32(value: number, minimum = 0): Uint8Array<ArrayBuffer> {
  integer(value, 4_294_967_295, minimum);
  return Uint8Array.of(value >>> 24, (value >>> 16) & 255, (value >>> 8) & 255, value & 255);
}

function binary(value: ReadonlyBytes): Uint8Array<ArrayBuffer> {
  const length = binarySize(value, 65_535);
  const writer = new FrameWriter(length + 2);
  writer.uint16(length);
  writer.bytes(value, length);
  return writer.frame;
}

function variable(value: number): Uint8Array<ArrayBuffer> {
  integer(value, 268_435_455);
  const bytes = [];
  do {
    const digit = value % 128;
    value = Math.floor(value / 128);
    bytes.push(digit | (value > 0 ? 128 : 0));
  } while (value > 0);
  return Uint8Array.from(bytes);
}

function join(parts: readonly ReadonlyBytes[]): Uint8Array<ArrayBuffer> {
  const result = new Uint8Array(parts.reduce((size, part) => size + part.byteLength, 0));
  let offset = 0;
  for (const part of parts) {
    result.set(part, offset);
    offset += part.byteLength;
  }
  return result;
}

function checkString(value: string): void {
  if (value.includes('\u0000') || loneSurrogate.test(value)) throw new Error('Invalid MQTT UTF-8 string');
}

function utf8(value: string): Uint8Array<ArrayBuffer> {
  checkString(value);
  const bytes = encoder.encode(value);
  return join([uint16(bytes.length), bytes]);
}

/** The encoded size of an MQTT UTF-8 string, including its two-byte length. */
function stringSize(value: string): number {
  checkString(value);
  return 2 + integer(utf8Length(value), 65_535);
}

function variableSize(value: number): number {
  return variableByteIntegerSize(integer(value, 268_435_455));
}

function binarySize(value: unknown, maximum: number): number {
  if (!isBytes(value)) throw new RangeError('Invalid MQTT binary data');
  return integer(ownByteLength(value), maximum);
}

const none: readonly never[] = [];

/** Writes one frame into a single allocation. The caller sizes the frame first and checks each value it writes. */
class FrameWriter {
  readonly frame: Uint8Array<ArrayBuffer>;
  offset = 0;

  constructor(size: number, allocate?: (size: number) => Uint8Array<ArrayBuffer>) {
    this.frame = allocate === undefined ? new Uint8Array(size) : allocate(size);
  }

  byte(value: number): void {
    this.frame[this.offset++] = value;
  }

  uint16(value: number): void {
    this.frame[this.offset++] = value >> 8;
    this.frame[this.offset++] = value & 255;
  }

  variable(value: number): void {
    do {
      const digit = value % 128;
      value = Math.floor(value / 128);
      this.frame[this.offset++] = digit | (value > 0 ? 128 : 0);
    } while (value > 0);
  }

  /** Writes a string that `stringSize` accepted. ASCII is written directly, which avoids a TextEncoder call per field. */
  string(value: string): void {
    const { frame } = this;
    const start = this.offset;
    let index = start + 2;
    for (let unit = 0; unit < value.length; unit++) {
      const code = value.charCodeAt(unit);
      if (code > 0x7f) {
        index += encoder.encodeInto(value.slice(unit), frame.subarray(index)).written;
        break;
      }
      frame[index++] = code;
    }
    const length = index - start - 2;
    frame[start] = length >> 8;
    frame[start + 1] = length & 255;
    this.offset = index;
  }

  /**
   * The view comes from the reader or passed binarySize. A Subscription Identifier getter can resize its buffer after
   * Correlation Data is sized, so check the length again before copying the same view.
   */
  bytes(value: ReadonlyBytes, length: number): void {
    if (ownByteLength(value) !== length) throw new RangeError('MQTT bytes changed during encoding');
    this.frame.set(value, this.offset);
    this.offset += length;
  }
}

function topic(value: string, filter: boolean, sharedSubscriptions = false): void {
  if (filter && value.startsWith('$share/')) {
    if (!sharedSubscriptions) throw new Error('Unsupported shared subscription');
    const [, shareName = '', ...levels] = value.split('/');
    if (shareName.length === 0 || /[+#]/u.test(shareName) || levels.length === 0 || levels.join('/').length === 0)
      throw new Error('Invalid MQTT shared subscription');
    value = levels.join('/');
  }
  if (!value || (!filter && /[+#]/u.test(value))) throw new Error('Invalid MQTT topic');
  if (
    filter &&
    value.split('/').some((level: string, index: number, levels: readonly string[]) => {
      return (level.includes('#') && (level !== '#' || index !== levels.length - 1)) || (level.includes('+') && level !== '+');
    })
  )
    throw new Error('Invalid MQTT topic filter');
}

function propertySection(parts: readonly ReadonlyBytes[]): Uint8Array<ArrayBuffer> {
  // MQTT encodes an empty property section as one byte with value zero.
  if (parts.length === 0) return new Uint8Array(1);
  const body = join(parts);
  return join([variable(body.length), body]);
}

/** The Will fields that `encodeWill` reads. `WillMessage` in src/will.ts declares the two byte fields as `Uint8Array`, which prefer-readonly-parameter-types rejects. */
interface EncodableWill extends Readonly<Omit<WillMessage, 'payload' | 'correlationData'>> {
  readonly payload: ReadonlyBytes;
  readonly correlationData?: ReadonlyBytes;
}

function encodeWill(will: EncodableWill): Uint8Array<ArrayBuffer> {
  const payload = binary(will.payload);
  const parts: Uint8Array[] = [];
  for (const [key, value] of will.userProperties ?? []) parts.push(Uint8Array.of(0x26), utf8(key), utf8(value));
  if (will.delayInterval !== undefined) parts.push(Uint8Array.of(0x18), uint32(will.delayInterval));
  if (will.payloadFormatIndicator !== undefined) parts.push(Uint8Array.of(0x01, integer(will.payloadFormatIndicator, 1)));
  if (will.messageExpiryInterval !== undefined) parts.push(Uint8Array.of(0x02), uint32(will.messageExpiryInterval));
  if (will.contentType !== undefined) parts.push(Uint8Array.of(0x03), utf8(will.contentType));
  if (will.responseTopic !== undefined) parts.push(Uint8Array.of(0x08), utf8(responseTopic(will.responseTopic)));
  if (will.correlationData !== undefined) parts.push(Uint8Array.of(0x09), binary(will.correlationData));
  return join([propertySection(parts), utf8(will.topic), payload]);
}

type Connack = ReadonlyDeep<Extract<WirePacket, { cmd: 'connack' }>>;
function authenticationProperties(
  packet: ReadonlyDeep<Extract<WirePacket, { cmd: 'auth' | 'connect' | 'connack' }>>,
): Uint8Array[] {
  const parts: Uint8Array[] = [];
  const { authenticationMethod, authenticationData } = packet;
  if (packet.cmd === 'auth' || (packet.cmd === 'connect' && authenticationData !== undefined) || authenticationMethod !== undefined)
    parts.push(Uint8Array.of(0x15), utf8(requireMethod(authenticationMethod)));
  if (authenticationData !== undefined) parts.push(Uint8Array.of(0x16), binary(authenticationData));
  return parts;
}

function connackProperties(packet: Connack): Uint8Array[] {
  const parts: Uint8Array[] = [];
  if (packet.assignedClientIdentifier !== undefined) parts.push(Uint8Array.of(0x12), utf8(packet.assignedClientIdentifier));
  if (packet.maximumQoS !== undefined) parts.push(Uint8Array.of(0x24, integer(packet.maximumQoS, 1)));
  if (packet.topicAliasMaximum !== undefined) parts.push(Uint8Array.of(0x22), uint16(packet.topicAliasMaximum));
  if (packet.sessionExpiryInterval !== undefined) parts.push(Uint8Array.of(0x11), uint32(packet.sessionExpiryInterval));
  if (packet.serverKeepAlive !== undefined) parts.push(Uint8Array.of(0x13), uint16(packet.serverKeepAlive));
  parts.push(...authenticationProperties(packet));
  if (packet.responseInformation !== undefined) parts.push(Uint8Array.of(0x1a), utf8(packet.responseInformation));
  if (packet.retainAvailable !== undefined) parts.push(Uint8Array.of(0x25, packet.retainAvailable ? 1 : 0));
  if (packet.maximumPacketSize !== undefined) parts.push(Uint8Array.of(0x27), uint32(packet.maximumPacketSize, 1));
  if (packet.wildcardSubscriptionAvailable !== undefined)
    parts.push(Uint8Array.of(0x28, packet.wildcardSubscriptionAvailable ? 1 : 0));
  if (packet.subscriptionIdentifiersAvailable !== undefined)
    parts.push(Uint8Array.of(0x29, packet.subscriptionIdentifiersAvailable ? 1 : 0));
  if (packet.sharedSubscriptionAvailable !== undefined) parts.push(Uint8Array.of(0x2a, packet.sharedSubscriptionAvailable ? 1 : 0));
  return parts;
}

function properties(
  packet: ReadonlyDeep<Exclude<WirePacket, { cmd: 'pingreq' | 'pingresp' }>>,
  connack?: (packet: Connack) => Uint8Array[],
): Uint8Array<ArrayBuffer> {
  const parts: Uint8Array[] = [];
  for (const [key, value] of packet.userProperties ?? []) parts.push(Uint8Array.of(0x26), utf8(key), utf8(value));
  if ((packet.cmd === 'connect' || packet.cmd === 'connack') && packet.receiveMaximum !== undefined)
    parts.push(Uint8Array.of(0x21), uint16(integer(packet.receiveMaximum, 65_535, 1)));
  if (packet.cmd === 'connect') {
    if (packet.maximumPacketSize !== undefined) parts.push(Uint8Array.of(0x27), uint32(packet.maximumPacketSize, 1));
    if (packet.sessionExpiryInterval !== undefined) parts.push(Uint8Array.of(0x11), uint32(packet.sessionExpiryInterval));
  }
  if (packet.cmd === 'connack' && connack) parts.push(...connack(packet));
  if (packet.cmd === 'auth' || packet.cmd === 'connect') parts.push(...authenticationProperties(packet));
  if (packet.cmd === 'subscribe' && packet.subscriptionIdentifier !== undefined)
    parts.push(Uint8Array.of(0x0b), variable(integer(packet.subscriptionIdentifier, 268_435_455, 1)));
  if ((packet.cmd === 'connack' || packet.cmd === 'disconnect') && packet.serverReference !== undefined)
    parts.push(Uint8Array.of(0x1c), utf8(packet.serverReference));
  if (
    packet.cmd !== 'connect' &&
    packet.cmd !== 'publish' &&
    packet.cmd !== 'subscribe' &&
    packet.cmd !== 'unsubscribe' &&
    packet.reasonString !== undefined
  )
    parts.push(Uint8Array.of(0x1f), utf8(packet.reasonString));
  return propertySection(parts);
}

function requireMethod(method: string | undefined): string {
  if (typeof method !== 'string') throw new ProtocolInputError('Missing MQTT Authentication Method', 0x82);
  return method;
}

function authReason(code: number): 0 | 0x18 | 0x19 {
  if (code !== 0 && code !== 0x18 && code !== 0x19) throw new ProtocolInputError('Invalid AUTH reason code', 0x82);
  return code;
}

/** MQTT 5 preview profile. Unsupported packet forms and properties are rejected. */
export function encodePacket(
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The only type the rule accepts here is `ReadonlyDeep<WirePacket>`, and `ReadonlyDeep` is not exported. A consumer who reads the declaration of `encodePacket`, or types a variable for its packet, would meet a type they cannot import and would have to copy its definition.
  packet: Readonly<WirePacket>,
  { sharedSubscriptions = false }: Readonly<{ sharedSubscriptions?: boolean }> = {},
): Uint8Array<ArrayBuffer> {
  const cmd = packet.cmd;
  if (cmd === 'connack') {
    checkFields(packet, connackFields);
    if (!connackCodes.has(packet.reasonCode) || (packet.reasonCode !== 0 && packet.sessionPresent))
      throw new Error('Invalid CONNACK');
    return frame(
      0x20,
      join([Uint8Array.of(packet.sessionPresent ? 1 : 0, packet.reasonCode), properties(packet, connackProperties)]),
    );
  }
  checkFields(packet, packetFields[cmd] ?? brokerFields[cmd]);
  return encodeAfterConnack(packet, sharedSubscriptions);
}

/** The authentication queue can hold control packets after CONNACK while it verifies the broker proof. */
export function encodeAfterConnack(
  packet: ReadonlyDeep<Exclude<WirePacket, { cmd: 'connack' }>>,
  sharedSubscriptions = false,
): Uint8Array<ArrayBuffer> {
  const cmd = packet.cmd;
  if (cmd === 'suback' || cmd === 'unsuback') {
    integer(packet.messageId, 65_535, 1);
    if (packet.granted.length === 0 || packet.granted.some((code) => !isSubscriptionReason(packet.cmd, code)))
      throw new Error('Invalid ' + packet.cmd.toUpperCase());
    return frame(
      cmd === 'suback' ? 0x90 : 0xb0,
      join([uint16(packet.messageId), properties(packet), Uint8Array.from(packet.granted)]),
    );
  }
  if (cmd === 'pingresp') return Uint8Array.of(0xd0, 0);
  return encodeClient(packet, sharedSubscriptions);
}

function checkFields(packet: ReadonlyDeep<WirePacket>, fields: readonly string[] | undefined): void {
  if (!fields) throw new Error('Unsupported MQTT encoder field or packet');
  // Object.keys would allocate an array for every packet.
  for (const field in packet)
    if (!fields.includes(field) && Object.hasOwn(packet, field)) throw new Error('Unsupported MQTT encoder field or packet');
}

/** Keep the allocator out of the public codec options. A caller owns the entire buffer returned by encodePacket. */
export function encodeFrame(
  packet: ReadonlyDeep<ClientPacket>,
  sharedSubscriptions: boolean,
  allocate?: (size: number) => Uint8Array<ArrayBuffer>,
  // Only the session can supply the length of a checked topic. The public codec always checks its own input.
  topicBytes?: number,
): Uint8Array<ArrayBuffer> {
  return encodeClient(packet, sharedSubscriptions, allocate, topicBytes);
}

function encodeClient(
  packet: ReadonlyDeep<ClientPacket | AuthPacket>,
  sharedSubscriptions: boolean,
  allocate?: (size: number) => Uint8Array<ArrayBuffer>,
  topicBytes?: number,
): Uint8Array<ArrayBuffer> {
  let header: number;
  let body: Uint8Array;
  switch (packet.cmd) {
    case 'connect': {
      const will = captureWill(packet.will, false);
      const willFlags = will === undefined ? 0 : 4 | ((will.qos ?? 0) << 3) | (will.retain === true ? 32 : 0);
      const flags =
        (packet.cleanStart === false ? 0 : 2) |
        (packet.username === undefined ? 0 : 128) |
        (packet.password === undefined ? 0 : 64) |
        willFlags;
      const parts = [
        Uint8Array.of(0, 4, 77, 81, 84, 84, 5, flags),
        uint16(packet.keepAlive ?? 0),
        properties(packet),
        utf8(packet.clientId),
      ];
      if (will !== undefined) parts.push(encodeWill(will));
      if (packet.username !== undefined) parts.push(utf8(packet.username));
      if (packet.password !== undefined) parts.push(join([uint16(packet.password.length), packet.password]));
      header = 0x10;
      body = join(parts);
      break;
    }
    case 'publish': {
      // Every field and User Property is read once. The checks and the writes use those values, and the frame is allocated
      // once.
      const {
        topic: name,
        qos,
        dup,
        retain,
        payload,
        userProperties: pairs,
        payloadFormatIndicator,
        messageExpiryInterval,
        contentType,
        responseTopic: replyTopic,
        correlationData,
        subscriptionIdentifiers: identifiersIn,
      } = packet;
      if (topicBytes === undefined) topic(name, false);
      header = 0x30 | (retain === true ? 1 : 0);
      integer(qos ?? 0, 2);
      if (qos === 1 || qos === 2) header |= (qos << 1) | (dup === true ? 8 : 0);
      else if ('messageId' in packet || 'dup' in packet) throw new Error('Unsupported QoS 0 PUBLISH field');
      const topicSize = topicBytes === undefined ? stringSize(name) : 2 + topicBytes;
      const messageId = qos === 1 || qos === 2 ? integer(packet.messageId, 65_535, 1) : undefined;
      let propertySize = 0;
      // Key, value, key, value. Allocated only when the packet has User Properties. `??` treats a null from a JavaScript
      // caller as empty, as the other packets do.
      let strings: string[] | undefined;
      for (const [key, value] of pairs ?? none) {
        propertySize += 1 + stringSize(key) + stringSize(value);
        (strings ??= []).push(key, value);
      }
      if (payloadFormatIndicator !== undefined) {
        integer(payloadFormatIndicator, 1);
        propertySize += 2;
      }
      if (messageExpiryInterval !== undefined) {
        integer(messageExpiryInterval, 4_294_967_295);
        propertySize += 5;
      }
      if (contentType !== undefined) propertySize += 1 + stringSize(contentType);
      const reply = replyTopic === undefined ? undefined : responseTopic(replyTopic);
      if (reply !== undefined) propertySize += 1 + stringSize(reply);
      const correlationSize = correlationData === undefined ? 0 : binarySize(correlationData, 65_535);
      if (correlationData !== undefined) propertySize += 3 + correlationSize;
      let identifiers: number[] | undefined;
      for (const identifier of identifiersIn ?? none) {
        propertySize += 1 + variableSize(integer(identifier, 268_435_455, 1));
        (identifiers ??= []).push(identifier);
      }
      const payloadSize = binarySize(payload, 268_435_455);
      const remaining = topicSize + (messageId === undefined ? 0 : 2) + variableSize(propertySize) + propertySize + payloadSize;
      const writer = new FrameWriter(1 + variableSize(remaining) + remaining, allocate);
      writer.byte(header);
      writer.variable(remaining);
      writer.string(name);
      if (messageId !== undefined) writer.uint16(messageId);
      writer.variable(propertySize);
      for (let index = 0; index < (strings?.length ?? 0); index += 2) {
        writer.byte(0x26);
        writer.string(strings?.[index] ?? '');
        writer.string(strings?.[index + 1] ?? '');
      }
      if (payloadFormatIndicator !== undefined) {
        writer.byte(0x01);
        writer.byte(payloadFormatIndicator);
      }
      if (messageExpiryInterval !== undefined) {
        writer.byte(0x02);
        writer.uint16(Math.floor(messageExpiryInterval / 65_536));
        writer.uint16(messageExpiryInterval % 65_536);
      }
      if (contentType !== undefined) {
        writer.byte(0x03);
        writer.string(contentType);
      }
      if (reply !== undefined) {
        writer.byte(0x08);
        writer.string(reply);
      }
      if (correlationData !== undefined) {
        writer.byte(0x09);
        writer.uint16(correlationSize);
        writer.bytes(correlationData, correlationSize);
      }
      for (const identifier of identifiers ?? none) {
        writer.byte(0x0b);
        writer.variable(identifier);
      }
      writer.bytes(payload, payloadSize);
      return writer.frame;
    }
    case 'puback':
    case 'pubrec':
    case 'pubrel':
    case 'pubcomp': {
      const { cmd, reasonCode } = packet;
      const messageId = integer(packet.messageId, 65_535, 1);
      if (!isAcknowledgmentReason(cmd, reasonCode)) throw new Error('Invalid ' + cmd.toUpperCase() + ' reason code');
      header = cmd === 'puback' ? 0x40 : cmd === 'pubrec' ? 0x50 : cmd === 'pubrel' ? 0x62 : 0x70;
      const encodedProperties = properties(packet);
      // The common case, written in one piece. MQTT 5 section 3.4.2.1 lets it leave out the reason code.
      if (reasonCode === 0 && encodedProperties.length === 1) return Uint8Array.of(header, 2, messageId >> 8, messageId & 255);
      const start = Uint8Array.of(messageId >> 8, messageId & 255, reasonCode);
      body = encodedProperties.length > 1 ? join([start, encodedProperties]) : start;
      break;
    }
    case 'subscribe':
    case 'unsubscribe': {
      integer(packet.messageId, 65_535, 1);
      // Read once, so the filters that go out are the ones the options were checked against.
      const topics = [...packet.topics];
      if (topics.length === 0) throw new Error('Empty ' + packet.cmd.toUpperCase());
      header = packet.cmd === 'subscribe' ? 0x82 : 0xa2;
      const subscriptionOptions = packet.cmd === 'subscribe' ? subscriptionByte(packet, topics) : 0;
      body = join([
        uint16(packet.messageId),
        properties(packet),
        ...topics.map((value) => {
          topic(value, true, sharedSubscriptions);
          const filter = utf8(value);
          return packet.cmd === 'subscribe' ? join([filter, Uint8Array.of(subscriptionOptions)]) : filter;
        }),
      ]);
      break;
    }
    case 'pingreq':
      return Uint8Array.of(0xc0, 0);
    case 'auth':
      header = 0xf0;
      body = join([Uint8Array.of(authReason(packet.reasonCode)), properties(packet)]);
      break;
    case 'disconnect': {
      const reasonCode = packet.reasonCode ?? 0;
      if (reasonCode !== 0 && !disconnectReasons.has(reasonCode)) throw new Error('Invalid DISCONNECT reason code');
      const encodedProperties = properties(packet);
      if (encodedProperties.length > 1)
        return join([Uint8Array.of(0xe0), variable(1 + encodedProperties.length), Uint8Array.of(reasonCode), encodedProperties]);
      return reasonCode === 0 ? Uint8Array.of(0xe0, 0) : Uint8Array.of(0xe0, 1, reasonCode);
    }
  }
  return frame(header, body);
}

function frame(header: number, body: ReadonlyBytes): Uint8Array<ArrayBuffer> {
  return join([Uint8Array.of(header), variable(body.length), body]);
}

type SubscribePacket = Extract<WirePacket, { cmd: 'subscribe' }>;

/** The Subscription Options byte (MQTT 5 section 3.8.3.1), the same for every filter in `topics`. */
function subscriptionByte(
  { qos = 0, noLocal, retainAsPublished, retainHandling = 0 }: Readonly<SubscribePacket>,
  topics: readonly string[],
): number {
  for (const filter of topics) {
    const problem = subscriptionFlagsProblem(filter, { noLocal, retainAsPublished, retainHandling });
    if (problem !== undefined) throw new Error(problem);
  }
  return integer(qos, 2) | (noLocal === true ? 4 : 0) | (retainAsPublished === true ? 8 : 0) | (retainHandling << 4);
}

/** The value of a two-bit field that has no meaning for 3. */
function subscriptionLevel(bits: number): 0 | 1 | 2 | undefined {
  return bits === 0 || bits === 1 || bits === 2 ? bits : undefined;
}

/** The fields of a Subscription Options byte. A field with its default is absent. */
function subscriptionFields(byte: number): Pick<SubscribePacket, 'qos' | 'noLocal' | 'retainAsPublished' | 'retainHandling'> {
  const qos = subscriptionLevel(byte & 3);
  const retainHandling = subscriptionLevel((byte >> 4) & 3);
  if (byte > 0x3f || qos === undefined || retainHandling === undefined) throw new Error('Unsupported subscription options');
  return {
    ...(qos === 0 ? {} : { qos }),
    ...((byte & 4) === 0 ? {} : { noLocal: true }),
    ...((byte & 8) === 0 ? {} : { retainAsPublished: true }),
    ...(retainHandling === 0 ? {} : { retainHandling }),
  };
}

/** MQTT-2.2.1-3 forbids a zero Packet Identifier. */
function packetIdentifier(messageId: number): number {
  if (messageId === 0) throw new ProtocolInputError('MQTT integer out of range', 0x82);
  return messageId;
}

/** All four acknowledgments share the same fields before the optional property section. */
export function decodeAcknowledgment(header: 0x40 | 0x50 | 0x62 | 0x70, messageId: number, reasonCode: number) {
  packetIdentifier(messageId);
  const cmd = header === 0x40 ? 'puback' : header === 0x50 ? 'pubrec' : header === 0x62 ? 'pubrel' : 'pubcomp';
  if (!isAcknowledgmentReason(cmd, reasonCode)) throw new ProtocolInputError('Invalid ' + cmd.toUpperCase() + ' reason code', 0x82);
  return { cmd, messageId, reasonCode } as const;
}

class Reader {
  private readonly bytes: Uint8Array;
  offset = 0;
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. The decoder returns views of these bytes as the payload, password, Will payload, Correlation Data and Authentication Data that the application owns and may write, so a read-only type would be false, and a true one needs a copy of every such field. test/bench/payload-view.ts measures about 15 ns and 128 bytes more for a 16-byte field and more than 1 microsecond for a 256-byte field (docs/measurements.md).
  constructor(bytes: Uint8Array) {
    this.bytes = bytes;
  }
  get remaining(): number {
    return this.bytes.length - this.offset;
  }
  take(size: number): Uint8Array {
    if (size > this.remaining) throw new ProtocolInputError('Truncated MQTT field', 0x81);
    const value = this.bytes.subarray(this.offset, this.offset + size);
    this.offset += size;
    return value;
  }
  byte(): number {
    const value = this.bytes[this.offset];
    // A byte view yields undefined only past its end, so this is the bounds check.
    if (value === undefined) throw new ProtocolInputError('Truncated MQTT field', 0x81);
    this.offset++;
    return value;
  }
  uint16(): number {
    return this.byte() * 256 + this.byte();
  }
  uint32(): number {
    return this.uint16() * 65_536 + this.uint16();
  }
  variable(): number {
    let value = 0;
    for (let shift = 0; shift <= 21; shift += 7) {
      const digit = this.byte();
      if (digit < 128) {
        if (shift > 0 && digit === 0) throw new Error('Non-canonical MQTT variable integer');
        return value + (digit << shift);
      }
      value += (digit & 127) << shift;
    }
    throw new Error('Malformed MQTT variable integer');
  }
  string(): string {
    const size = this.uint16();
    if (size > this.remaining) throw new ProtocolInputError('Truncated MQTT field', 0x81);
    const value = decodeUtf8(this.bytes, this.offset, this.offset + size);
    if (value === undefined) throw new Error('Invalid MQTT UTF-8 string');
    this.offset += size;
    return value;
  }
  /** The PUBLISH Topic Name, with the messages the Node decoder has always reported for it. */
  publishTopic(): string {
    if (this.remaining < 2) throw new ProtocolInputError('Truncated MQTT PUBLISH topic', 0x81);
    const size = this.uint16();
    if (size > this.remaining) throw new ProtocolInputError('Truncated MQTT PUBLISH topic', 0x81);
    const value = decodeUtf8(this.bytes, this.offset, this.offset + size);
    if (value === undefined) throw new ProtocolInputError('Invalid MQTT PUBLISH topic UTF-8', 0x81);
    this.offset += size;
    return value;
  }
  /** Read the property section at the current offset. See readProperties for the checks. */
  properties(kind: PropertyKind): DecodedProperties {
    const section = readProperties(this.bytes, this.offset, kind);
    this.offset = section.end;
    return section.properties;
  }
  end(): void {
    if (this.remaining !== 0) throw new ProtocolInputError('Trailing MQTT bytes', 0x81);
  }
}

/** Advertise the client's inbound maximum without extending the public codec's CONNECT profile. */
export function encodeWithInboundTopicAliasMaximum(
  maximum: number,
  packet: ReadonlyDeep<ClientPacket>,
  sharedSubscriptions: boolean,
  allocate?: (size: number) => Uint8Array<ArrayBuffer>,
  topicBytes?: number,
): Uint8Array<ArrayBuffer> {
  const original = encodeFrame(packet, sharedSubscriptions, allocate, topicBytes);
  if (packet.cmd !== 'connect') return original;
  const reader = new Reader(original);
  const header = reader.byte();
  const originalRemaining = reader.variable();
  const variableHeader = reader.take(10);
  const originalProperties = reader.variable();
  const propertyLength = originalProperties + 3;
  const remaining = originalRemaining + 3 + variableSize(propertyLength) - variableSize(originalProperties);
  const writer = new FrameWriter(1 + variableSize(remaining) + remaining);
  writer.byte(header);
  writer.variable(remaining);
  writer.bytes(variableHeader, variableHeader.length);
  writer.variable(propertyLength);
  writer.byte(0x22);
  writer.uint16(maximum);
  const tail = reader.take(reader.remaining);
  writer.bytes(tail, tail.length);
  return writer.frame;
}

/**
 * Encode a session PUBLISH with a Topic Alias in one pass. With `omitTopic` the frame leaves out the topic that the alias
 * already names. Returns undefined when the frame would exceed `maximumPacketSize` or the MQTT packet size limit.
 */
function encodeAliasedPublish(
  packet: ReadonlyDeep<Extract<ClientPacket, { cmd: 'publish' }>>,
  alias: number,
  omitTopic: boolean,
  maximumPacketSize: number,
  allocate?: (size: number) => Uint8Array<ArrayBuffer>,
  topicBytes?: number,
): Uint8Array<ArrayBuffer> | undefined {
  // Every field and User Property is read once, as in `encodeClient`.
  const {
    topic: name,
    qos,
    dup,
    retain,
    payload,
    userProperties: pairs,
    payloadFormatIndicator,
    messageExpiryInterval,
    contentType,
    responseTopic: replyTopic,
    correlationData,
    subscriptionIdentifiers: identifiersIn,
  } = packet;
  if (!omitTopic && topicBytes === undefined) topic(name, false);
  let header = 0x30 | (retain === true ? 1 : 0);
  integer(qos ?? 0, 2);
  if (qos === 1 || qos === 2) header |= (qos << 1) | (dup === true ? 8 : 0);
  else if ('messageId' in packet || 'dup' in packet) throw new Error('Unsupported QoS 0 PUBLISH field');
  const topicSize = omitTopic ? 2 : topicBytes === undefined ? stringSize(name) : 2 + topicBytes;
  const messageId = qos === 1 || qos === 2 ? integer(packet.messageId, 65_535, 1) : undefined;
  // The Topic Alias property takes 3 bytes.
  let propertySize = 3;
  let strings: string[] | undefined;
  for (const [key, value] of pairs ?? none) {
    propertySize += 1 + stringSize(key) + stringSize(value);
    (strings ??= []).push(key, value);
  }
  if (payloadFormatIndicator !== undefined) {
    integer(payloadFormatIndicator, 1);
    propertySize += 2;
  }
  if (messageExpiryInterval !== undefined) {
    integer(messageExpiryInterval, 4_294_967_295);
    propertySize += 5;
  }
  if (contentType !== undefined) propertySize += 1 + stringSize(contentType);
  const reply = replyTopic === undefined ? undefined : responseTopic(replyTopic);
  if (reply !== undefined) propertySize += 1 + stringSize(reply);
  const correlationSize = correlationData === undefined ? 0 : binarySize(correlationData, 65_535);
  if (correlationData !== undefined) propertySize += 3 + correlationSize;
  let identifiers: number[] | undefined;
  for (const identifier of identifiersIn ?? none) {
    propertySize += 1 + variableSize(integer(identifier, 268_435_455, 1));
    (identifiers ??= []).push(identifier);
  }
  const payloadSize = binarySize(payload, 268_435_455);
  if (propertySize > 268_435_455) return undefined;
  const remaining =
    topicSize + (messageId === undefined ? 0 : 2) + variableByteIntegerSize(propertySize) + propertySize + payloadSize;
  if (remaining > 268_435_455) return undefined;
  const length = 1 + variableByteIntegerSize(remaining) + remaining;
  if (length > maximumPacketSize) return undefined;
  const writer = new FrameWriter(length, allocate);
  writer.byte(header);
  writer.variable(remaining);
  if (omitTopic) writer.uint16(0);
  else writer.string(name);
  if (messageId !== undefined) writer.uint16(messageId);
  writer.variable(propertySize);
  writer.byte(0x23);
  writer.uint16(alias);
  for (let index = 0; index < (strings?.length ?? 0); index += 2) {
    writer.byte(0x26);
    writer.string(strings?.[index] ?? '');
    writer.string(strings?.[index + 1] ?? '');
  }
  if (payloadFormatIndicator !== undefined) {
    writer.byte(0x01);
    writer.byte(payloadFormatIndicator);
  }
  if (messageExpiryInterval !== undefined) {
    writer.byte(0x02);
    writer.uint16(Math.floor(messageExpiryInterval / 65_536));
    writer.uint16(messageExpiryInterval % 65_536);
  }
  if (contentType !== undefined) {
    writer.byte(0x03);
    writer.string(contentType);
  }
  if (reply !== undefined) {
    writer.byte(0x08);
    writer.string(reply);
  }
  if (correlationData !== undefined) {
    writer.byte(0x09);
    writer.uint16(correlationSize);
    writer.bytes(correlationData, correlationSize);
  }
  for (const identifier of identifiers ?? none) {
    writer.byte(0x0b);
    writer.variable(identifier);
  }
  writer.bytes(payload, payloadSize);
  return writer.frame;
}

/** Encode a session PUBLISH that binds its topic to `alias`, or undefined when the alias makes it too large. */
export function encodePublishBinding(
  packet: ReadonlyDeep<Extract<ClientPacket, { cmd: 'publish' }>>,
  alias: number,
  maximumPacketSize = Number.POSITIVE_INFINITY,
  allocate?: (size: number) => Uint8Array<ArrayBuffer>,
  topicBytes?: number,
): Uint8Array<ArrayBuffer> | undefined {
  return encodeAliasedPublish(packet, alias, false, maximumPacketSize, allocate, topicBytes);
}

/** Encode a session PUBLISH whose topic is already bound on this connection. */
export function encodePublishWithBoundAlias(
  packet: ReadonlyDeep<Extract<ClientPacket, { cmd: 'publish' }>>,
  alias: number,
  allocate?: (size: number) => Uint8Array<ArrayBuffer>,
): Uint8Array<ArrayBuffer> {
  if (
    packet.userProperties !== undefined ||
    packet.payloadFormatIndicator !== undefined ||
    packet.messageExpiryInterval !== undefined ||
    packet.contentType !== undefined ||
    packet.responseTopic !== undefined ||
    packet.correlationData !== undefined ||
    packet.subscriptionIdentifiers !== undefined
  ) {
    const frame = encodeAliasedPublish(packet, alias, true, Number.POSITIVE_INFINITY, allocate);
    if (frame === undefined) throw new RangeError('MQTT PUBLISH with a bound alias is too large');
    return frame;
  }
  const { qos, payload, retain, dup, messageId } = packet;
  const payloadSize = binarySize(payload, 268_435_455);
  const remaining = 6 + (messageId === undefined ? 0 : 2) + payloadSize;
  const writer = new FrameWriter(1 + variableSize(remaining) + remaining, allocate);
  writer.byte(0x30 | ((qos ?? 0) << 1) | (retain === true ? 1 : 0) | (dup === true ? 8 : 0));
  writer.variable(remaining);
  writer.uint16(0);
  if (messageId !== undefined) writer.uint16(messageId);
  writer.byte(3);
  writer.byte(0x23);
  writer.uint16(alias);
  writer.bytes(payload, payloadSize);
  return writer.frame;
}

const publicHeaders: ReadonlySet<number> = new Set([
  0x10, 0x20, 0x30, 0x31, 0x32, 0x33, 0x34, 0x35, 0x3a, 0x3b, 0x3c, 0x3d, 0x40, 0x50, 0x62, 0x70, 0x82, 0x90, 0xa2, 0xb0, 0xc0,
  0xd0, 0xe0, 0xf0,
]);

function validateHeader(header: number): void {
  if (!publicHeaders.has(header)) {
    throw new Error('Unsupported MQTT packet or invalid fixed-header flags');
  }
}

// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. The decoder returns views of these bytes as the payload, password, Will payload, Correlation Data and Authentication Data that the application owns and may write, so a read-only type would be false, and a true one needs a copy of every such field. test/bench/payload-view.ts measures about 15 ns and 128 bytes more for a 16-byte field and more than 1 microsecond for a 256-byte field (docs/measurements.md).
function decodeFrame(frame: Uint8Array): WirePacket {
  const header = frame[0];
  // A byte view yields undefined only past its end, so this is the bounds check.
  if (header === undefined) throw new ProtocolInputError('Truncated MQTT field', 0x81);
  // The client framer rejects these four commands on the first byte. Keep their decoders in the public codec so a
  // client bundle can omit them.
  if (header !== 0x10 && header !== 0x82 && header !== 0xa2 && header !== 0xc0) return decodeBody(header, frame, 1, true);
  const reader = new Reader(frame);
  reader.offset = 1;
  reader.variable();
  let packet: WirePacket;
  switch (header) {
    case 0x10: {
      if (reader.string() !== 'MQTT' || reader.byte() !== 5) throw new Error('Unsupported MQTT version');
      const flags = reader.byte();
      const hasWill = (flags & 4) !== 0;
      const willQos = (flags >> 3) & 3;
      if ((flags & 1) !== 0 || ((flags & 0x38) !== 0 && !hasWill) || willQos === 3) throw new Error('Unsupported CONNECT flags');
      const keepAlive = reader.uint16();
      const props = reader.properties('connect');
      if (props.authenticationData !== undefined) requireMethod(props.authenticationMethod);
      packet = {
        cmd: 'connect',
        clientId: reader.string(),
        cleanStart: (flags & 2) !== 0,
        keepAlive,
        ...props,
      };
      if (hasWill) {
        const willProps = reader.properties('will');
        const willTopic = reader.string();
        topic(willTopic, false);
        const payload = reader.take(reader.uint16());
        validateWillPayload(payload, willProps.payloadFormatIndicator);
        packet.will = {
          topic: willTopic,
          payload,
          qos: willQos === 2 ? 2 : willQos === 1 ? 1 : 0,
          retain: (flags & 32) !== 0,
          ...willProps,
        };
      }
      if (flags & 128) packet.username = reader.string();
      if (flags & 64) packet.password = reader.take(reader.uint16());
      break;
    }
    case 0x82:
    case 0xa2: {
      const cmd = header === 0x82 ? 'subscribe' : 'unsubscribe';
      const messageId = packetIdentifier(reader.uint16());
      const props = reader.properties(cmd);
      const topics = [];
      let shared: number | undefined;
      while (reader.remaining > 0) {
        const name = reader.string();
        topic(name, true);
        if (cmd === 'subscribe') {
          const options = reader.byte();
          if (shared !== undefined && options !== shared) throw new Error('Unsupported subscription options');
          shared = options;
        }
        topics.push(name);
      }
      if (topics.length === 0) throw new Error('Empty ' + cmd.toUpperCase());
      packet =
        cmd === 'subscribe'
          ? { cmd, messageId, topics, ...subscriptionFields(shared ?? 0), ...props }
          : { cmd, messageId, topics, ...props };
      break;
    }
    case 0xc0:
      packet = { cmd: 'pingreq' };
      break;
  }
  reader.end();
  return packet;
}

/**
 * Decode one packet from its fixed-header byte and the bytes that follow it, starting at the Remaining Length.
 * The caller owns the fixed-header checks, the direction check and the Topic Alias policy.
 * When `bodyStart` is given, the framer already validated the Remaining Length ending at `bodyStart`.
 */
// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. The decoder returns views of these bytes as the payload, password, Will payload, Correlation Data and Authentication Data that the application owns and may write, so a read-only type would be false, and a true one needs a copy of every such field. test/bench/payload-view.ts measures about 15 ns and 128 bytes more for a 16-byte field and more than 1 microsecond for a 256-byte field (docs/measurements.md).
export function decodeFramedPacket(header: number, lengthAndBody: Uint8Array, bodyStart?: number): FramedPacket {
  return decodeBody(header, lengthAndBody, bodyStart === undefined ? 0 : ~bodyStart, false);
}

/** Decode the packet whose Remaining Length starts at `start`, or whose body starts at `~start` when negative. */
// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost performance. The decoder returns views of these bytes as the payload, password, Will payload, Correlation Data and Authentication Data that the application owns and may write, so a read-only type would be false, and a true one needs a copy of every such field. test/bench/payload-view.ts measures about 15 ns and 128 bytes more for a 16-byte field and more than 1 microsecond for a 256-byte field (docs/measurements.md).
function decodeBody(header: number, bytes: Uint8Array, start: number, checkInboundTopic: boolean): FramedPacket {
  const reader = new Reader(bytes);
  if (start < 0) reader.offset = ~start;
  else {
    reader.offset = start;
    reader.variable();
  }
  let packet: FramedPacket;
  switch (header) {
    case 0x20: {
      const flags = reader.byte();
      const reasonCode = reader.byte();
      if (flags > 1) throw new ProtocolInputError('Invalid CONNACK', 0x81);
      if (!connackCodes.has(reasonCode) || (reasonCode !== 0 && flags !== 0)) throw new ProtocolInputError('Invalid CONNACK', 0x82);
      packet = {
        cmd: 'connack',
        sessionPresent: flags === 1,
        reasonCode,
        ...reader.properties('connack'),
      };
      break;
    }
    case 0x30:
    case 0x31:
    case 0x32:
    case 0x33:
    case 0x3a:
    case 0x3b:
    case 0x34:
    case 0x35:
    case 0x3c:
    case 0x3d: {
      const topic = reader.publishTopic();
      const messageId = (header & 6) === 0 ? undefined : packetIdentifier(reader.uint16());
      const retain = (header & 1) !== 0;
      const qos = (header & 4) === 0 ? 1 : 2;
      const dup = (header & 8) !== 0;
      let props: DecodedProperties | undefined;
      if (bytes[reader.offset] === 0 && reader.offset < bytes.length) reader.offset++;
      else props = reader.properties('publish');
      // The public decoder rejects any Topic Alias here. The framed decode leaves that policy to its caller.
      if (checkInboundTopic) validateInboundTopic(topic, props?.topicAlias !== undefined);
      const payload = reader.take(reader.remaining);
      packet =
        props === undefined
          ? messageId === undefined
            ? { cmd: 'publish', topic, payload, retain }
            : { cmd: 'publish', topic, payload, retain, qos, messageId, dup }
          : messageId === undefined
            ? { cmd: 'publish', topic, payload, retain, ...props }
            : { cmd: 'publish', topic, payload, retain, ...props, qos, messageId, dup };
      break;
    }
    case 0x90:
    case 0xb0: {
      const cmd = header === 0x90 ? 'suback' : 'unsuback';
      const messageId = packetIdentifier(reader.uint16());
      const props = reader.properties(cmd);
      const granted = Array.from(reader.take(reader.remaining));
      if (granted.length === 0) throw new ProtocolInputError('Invalid ' + cmd.toUpperCase(), 0x81);
      if (granted.some((code) => !isSubscriptionReason(cmd, code)))
        throw new ProtocolInputError('Invalid ' + cmd.toUpperCase(), 0x82);
      packet = { cmd, messageId, granted, ...props };
      break;
    }
    case 0xd0:
      packet = { cmd: 'pingresp' };
      break;
    case 0x40:
    case 0x50:
    case 0x62:
    case 0x70: {
      const messageId = reader.uint16();
      const acknowledgment = decodeAcknowledgment(header, messageId, reader.remaining === 0 ? 0 : reader.byte());
      packet = reader.remaining === 0 ? acknowledgment : { ...acknowledgment, ...reader.properties(acknowledgment.cmd) };
      break;
    }
    case 0xf0: {
      // Section 3.15.2.1 gives an empty AUTH an implicit success code, but 3.15.2.2.2 still requires the method.
      const empty = reader.remaining === 0;
      const reasonCode = empty ? 0 : authReason(reader.byte());
      const props = empty ? {} : reader.properties('auth');
      packet = { cmd: 'auth', reasonCode, ...props, authenticationMethod: requireMethod(props.authenticationMethod) };
      break;
    }
    case 0xe0: {
      const reasonCode = reader.remaining > 0 ? reader.byte() : 0;
      if (reasonCode !== 0 && !disconnectReasons.has(reasonCode))
        throw new ProtocolInputError('Invalid DISCONNECT reason code', 0x82);
      const props = reader.remaining > 0 ? reader.properties('disconnect') : {};
      packet = reasonCode === 0 ? { cmd: 'disconnect', ...props } : { cmd: 'disconnect', reasonCode, ...props };
      break;
    }
    default:
      throw new Error('Unsupported MQTT packet');
  }
  reader.end();
  return packet;
}

type PacketBytes = Readonly<Pick<Uint8Array, 'length' | 'subarray'>> & { readonly [index: number]: number };
type PacketBatch = WirePacket[] | { packets: WirePacket[]; error: Error };

/** Incremental, fail-closed decoder with a per-packet allocation limit. */
export class PacketDecoder {
  private readonly maxPacketBytes: number;
  private header: number[] = [];
  private frame: Uint8Array<ArrayBuffer> | undefined;
  private offset = 0;
  private failure: Error | undefined;
  private ended = false;
  constructor({ maxPacketBytes = 1024 * 1024 }: Readonly<{ maxPacketBytes?: number }> = {}) {
    this.maxPacketBytes = integer(maxPacketBytes, 268_435_460, 2);
  }
  push(bytes: ReadonlyBytes): WirePacket[] {
    const batch = this.pushBatch(bytes);
    if (!Array.isArray(batch)) throw batch.error;
    return batch;
  }

  /** Retain complete packets before an error so a transport can deliver them in wire order. */
  pushBatch(bytes: PacketBytes): PacketBatch {
    if (this.failure) return { packets: [], error: this.failure };
    if (this.ended) return { packets: [], error: new Error('MQTT decoder has ended') };
    const packets: WirePacket[] = [];
    let index = 0;
    try {
      while (index < bytes.length) {
        if (!this.frame) {
          const digit = bytes[index++];
          // The loop condition proved that index is inside bytes. A byte view yields undefined only past its end, where nothing is left to read.
          if (digit === undefined) break;
          this.header.push(digit);
          if (this.header.length === 1) {
            validateHeader(digit);
            continue;
          }
          if (digit & 128) {
            if (this.header.length === 5) throw new Error('Malformed MQTT Remaining Length');
            continue;
          }
          const size = new Reader(Uint8Array.from(this.header.slice(1))).variable() + this.header.length;
          if (size > this.maxPacketBytes) throw new Error('MQTT packet allocation limit exceeded');
          this.frame = new Uint8Array(size);
          this.frame.set(this.header);
          this.offset = this.header.length;
          this.header = [];
        }
        const size = Math.min(this.frame.length - this.offset, bytes.length - index);
        const part = bytes.subarray(index, index + size);
        this.frame.set(part, this.offset);
        index += size;
        // A view never yields more bytes than it holds, so only the bytes that arrived fill the frame.
        this.offset += part.length;
        if (this.offset === this.frame.length) {
          const frame = this.frame;
          this.frame = undefined;
          packets.push(decodeFrame(frame));
        }
      }
      return packets;
    } catch (error) {
      this.failure = error instanceof Error ? error : new Error('MQTT decode failed');
      this.frame = undefined;
      this.header = [];
      return { packets, error: this.failure };
    }
  }

  /** Validate end of input and permanently close this decoder. */
  finish(): void {
    if (this.failure) throw this.failure;
    if (this.header.length > 0 || this.frame !== undefined) {
      this.failure = new Error('Truncated MQTT packet at end of input');
      this.frame = undefined;
      this.header = [];
      this.offset = 0;
      throw this.failure;
    }
    this.ended = true;
  }
}
