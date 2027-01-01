import { MqttError } from './mqttError.js';
import { capacityExceeded, oversizedPacket, publishSize } from './publicationAdmission.js';
import type { UserProperty } from './wireProperties.js';
import { isBytes, maxBinaryBytes, ownByteLength, variableByteIntegerSize } from './util/bytes.js';
import { loneSurrogate, utf8Length } from './util/utf8.js';
import { validateMqttString, validateTopicName } from './util/validateTopic.js';

/** The MQTT 5 properties and flags a caller can set on a PUBLISH. */
export interface PublishProperties {
  /** Ask the broker to keep the message for future subscribers. The broker must allow it in CONNACK. */
  retain?: boolean;
  /** 1 marks the payload as UTF-8 text. A byte payload is then checked before it is sent. */
  payloadFormatIndicator?: 0 | 1;
  /** Seconds the broker keeps the message for subscribers that have not received it, from 0 to 4,294,967,295. */
  messageExpiryInterval?: number;
  /** A description of the payload, such as a MIME type. */
  contentType?: string;
  /** The topic a responder publishes the reply to. */
  responseTopic?: string;
  /** Opaque bytes that tie a reply to its request, at most 65,535 bytes. */
  correlationData?: Uint8Array;
  /** Key and value pairs in the order to send them. A key can repeat. */
  userProperties?: readonly UserProperty[];
}

/** A name that the application gives to a QoS 1 or QoS 2 publication. */
export interface PublicationTag {
  /**
   * Your own name for the message, such as the key of its database row. Its `length` is from 1 to 256. It stays on this
   * side and never reaches the broker. Every later report about the publication repeats it: `uncertain`, `inFlight`,
   * `resent`, `dropped` and the `puback`, `pubrec` and `pubcomp` events. A session file stores it. The client does not
   * check that a tag is unique. Needs QoS 1 or QoS 2, because nothing reports on a QoS 0 message.
   */
  tag?: string;
}

/** The properties a PUBLISH carries after validation. */
export interface PublicationProperties {
  readonly payloadFormatIndicator: 0 | 1 | undefined;
  readonly messageExpiryInterval: number | undefined;
  readonly contentType: string | undefined;
  readonly responseTopic: string | undefined;
  readonly correlationData: Uint8Array | undefined;
  readonly userProperties: readonly UserProperty[] | undefined;
}

/** A validated publication. The payload and Correlation Data are the caller's bytes, used as given. */
export interface OutgoingPublication {
  readonly topic: string;
  /** Present when publish already checked the immutable topic before reading the options. */
  readonly topicBytes?: number | undefined;
  readonly payload: Uint8Array;
  /** Set only on work claimed by an outbox lease. Public publish options cannot create one. */
  readonly outbox?: import('./outboxLease.js').BoxLink;
  readonly payloadBytes: number;
  readonly retain: boolean;
  /** Undefined when the caller set no property, so the PUBLISH packet carries no property keys. */
  readonly properties: PublicationProperties | undefined;
  /** Encoded property section, including its variable byte integer length. An empty section is one byte. */
  readonly propertyBytes: number;
  /** Only a new PUBLISH can wait for the native budget. Resends use the existing session conflict rule. */
  wait?: true;
  /** Set only when the caller gave one, so a publication without a tag keeps its object shape. */
  tag?: string;
  /** Present on a QoS 2 publication only, so QoS 0 and QoS 1 publications share one object shape. */
  readonly qos?: 2;
}

type RuntimeOptions = Readonly<Partial<Record<keyof PublishProperties | keyof PublicationTag, unknown>>>;

/** Small enough that the publication limits need no byte count of their own for the tags. */
const maxTagLength = 256;
const payloadEncoder = new TextEncoder();
const utf8Check = new TextDecoder('utf-8', { fatal: true });

function invalid(message: string): MqttError {
  return new MqttError('ERR_MQTT_INVALID_ARGUMENT', message);
}

/**
 * The rejection of a string payload with more code units than the publication byte limit, found without encoding it.
 * Each code unit takes one to three bytes, so the client counts the bytes only when those bounds straddle the packet
 * limit.
 */
function oversizedText(
  topicBytes: number,
  text: string,
  options: RuntimeOptions | undefined,
  packetLimit: number,
  qos: 0 | 1 | 2,
): MqttError {
  const propertyBytes = options === undefined ? 1 : capturedProperties(options).propertyBytes;
  if (publishSize(topicBytes, text.length, propertyBytes, qos) > packetLimit) return oversizedPacket();
  if (publishSize(topicBytes, 3 * text.length, propertyBytes, qos) <= packetLimit)
    return capacityExceeded('maxPendingPublishBytes');
  const size = publishSize(topicBytes, utf8Length(text, packetLimit), propertyBytes, qos);
  return size > packetLimit ? oversizedPacket() : capacityExceeded('maxPendingPublishBytes');
}

function validTag(tag: unknown, qos: 0 | 1 | 2): string {
  if (typeof tag !== 'string' || tag === '' || tag.length > maxTagLength || !validateMqttString(tag))
    throw invalid('MQTT publish tag must be a well-formed string of length 1 to 256 without U+0000');
  if (qos === 0) throw invalid('MQTT publish tag needs QoS 1 or QoS 2');
  return tag;
}

function optionalString(value: unknown, name: string): string | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'string' || !validateMqttString(value)) throw invalid('Invalid MQTT ' + name);
  return value;
}

export function optionalUserProperties(value: unknown): UserProperty[] | undefined {
  if (value === undefined) return undefined;
  if (!Array.isArray(value)) throw invalid('Invalid MQTT User Properties');
  const items: readonly unknown[] = value;
  const pairs: UserProperty[] = [];
  for (const item of items) {
    if (!Array.isArray(item) || item.length !== 2) throw invalid('Invalid MQTT User Property');
    const pair: readonly unknown[] = item;
    const [key, content] = pair;
    if (typeof key !== 'string' || typeof content !== 'string' || !validateMqttString(key) || !validateMqttString(content))
      throw invalid('Invalid MQTT User Property');
    pairs.push([key, content]);
  }
  return pairs;
}

const emptyProperties = { properties: undefined, propertyBytes: 1 } as const;

function capturedProperties(options: RuntimeOptions) {
  const { payloadFormatIndicator, messageExpiryInterval, contentType, responseTopic, correlationData, userProperties } = options;
  if (
    payloadFormatIndicator === undefined &&
    messageExpiryInterval === undefined &&
    contentType === undefined &&
    responseTopic === undefined &&
    correlationData === undefined &&
    userProperties === undefined
  )
    return emptyProperties;
  return validatedProperties(
    payloadFormatIndicator,
    messageExpiryInterval,
    contentType,
    responseTopic,
    correlationData,
    userProperties,
  );
}

// Keep validation out of the first compile for a PUBLISH without properties. An option can be a getter, so pass
// the six values already read instead of reading the options again.
function validatedProperties(
  payloadFormatIndicator: unknown,
  messageExpiryInterval: unknown,
  contentType: unknown,
  responseTopic: unknown,
  correlationData: unknown,
  userProperties: unknown,
): { properties: PublicationProperties; propertyBytes: number } {
  let size = 0;
  if (payloadFormatIndicator !== undefined) {
    if (payloadFormatIndicator !== 0 && payloadFormatIndicator !== 1) throw invalid('Invalid MQTT Payload Format Indicator');
    size += 2;
  }
  if (messageExpiryInterval !== undefined) {
    if (
      typeof messageExpiryInterval !== 'number' ||
      !Number.isInteger(messageExpiryInterval) ||
      messageExpiryInterval < 0 ||
      messageExpiryInterval > 0xffff_ffff
    )
      throw invalid('Invalid MQTT Message Expiry Interval');
    size += 5;
  }
  const content = optionalString(contentType, 'Content Type');
  if (content !== undefined) size += 3 + utf8Length(content);
  if (responseTopic !== undefined) {
    if (typeof responseTopic !== 'string' || !validateTopicName(responseTopic)) throw invalid('Invalid MQTT Response Topic');
    size += 3 + utf8Length(responseTopic);
  }
  if (correlationData !== undefined) {
    if (!isBytes(correlationData)) throw invalid('Invalid MQTT Correlation Data');
    const length = ownByteLength(correlationData);
    if (length > maxBinaryBytes) throw invalid('Invalid MQTT Correlation Data');
    size += 3 + length;
  }
  const pairs = optionalUserProperties(userProperties);
  for (const [key, value] of pairs ?? []) size += 5 + utf8Length(key) + utf8Length(value);
  return {
    properties: {
      payloadFormatIndicator,
      messageExpiryInterval,
      contentType: content,
      responseTopic,
      correlationData,
      userProperties: pairs,
    },
    propertyBytes: variableByteIntegerSize(size) + size,
  };
}

/**
 * The longest text, in UTF-16 code units, that a loop reads character by character. Each character costs such a loop
 * about as many instructions as the last one, while TextEncoder costs little more for a long text than for a short one.
 * Without a limit, a QoS 0 publication on the direct path took 42% fewer instructions than through TextEncoder with 16
 * characters and 12% fewer with 64. It took 16% more with 128 characters and almost five times as many with 1,024.
 */
export const shortTextLength = 64;

/** Return the byte length when `payload` is a short in-bounds ASCII string or a byte view, or -1 to fall back. */
export function directPayloadBytes(payload: unknown, maxBytes: number, packetLimit: number): number {
  if (typeof payload === 'string') {
    const { length } = payload;
    if (length > shortTextLength || length > packetLimit || length > maxBytes) return -1;
    for (let index = 0; index < length; index++) if (payload.charCodeAt(index) > 0x7f) return -1;
    return length;
  }
  return isBytes(payload) ? ownByteLength(payload) : -1;
}

function checkUtf16(payload: string): void {
  if (loneSurrogate.test(payload)) throw invalid('MQTT publish payload is not well-formed UTF-16');
}

/**
 * Holds the bytes of a short text while its characters are checked, so that a text with a later character outside ASCII
 * leaves no array behind.
 */
const shortText = new Uint8Array(shortTextLength);

/**
 * Encode a short ASCII text in one pass, which also shows that it has no lone surrogate. Any other text gets one check
 * for lone surrogates and goes through TextEncoder.
 */
function encodeTextPayload(payload: string): Uint8Array {
  const { length } = payload;
  if (length <= shortTextLength) {
    let index = 0;
    for (; index < length; index++) {
      const code = payload.charCodeAt(index);
      if (code > 0x7f) break;
      shortText[index] = code;
    }
    if (index === length) return shortText.slice(0, length);
  }
  checkUtf16(payload);
  return payloadEncoder.encode(payload);
}

/**
 * Validate a publish call before admission, so that a bad argument rejects with ERR_MQTT_INVALID_ARGUMENT instead of
 * failing in the encoder, which would end the session. `maxBytes` is the publication byte limit, and `packetLimit` the
 * largest packet the client may send. A publication over the packet limit rejects with that message, even when it is
 * also over the byte limit.
 */
export function capturePublication(
  topic: string,
  payload: unknown,
  options: RuntimeOptions | undefined,
  retainAvailable: boolean,
  maxBytes: number,
  packetLimit: number,
  qos: 0 | 1 | 2,
  topicBytes?: number,
): OutgoingPublication {
  let bytes: Uint8Array;
  let payloadBytes: number;
  if (typeof payload === 'string') {
    // Each code unit encodes to at least one byte, so a longer string cannot pass admission.
    if (payload.length > packetLimit || payload.length > maxBytes) {
      checkUtf16(payload);
      if (payload.length > packetLimit) throw oversizedPacket();
      throw oversizedText(topicBytes ?? utf8Length(topic), payload, options, packetLimit, qos);
    }
    bytes = encodeTextPayload(payload);
    payloadBytes = bytes.byteLength;
  } else if (isBytes(payload)) {
    bytes = payload;
    payloadBytes = ownByteLength(bytes);
  } else throw invalid('MQTT publish payload must be a string or a Uint8Array');
  let retain = false;
  let properties: PublicationProperties | undefined;
  let propertyBytes = 1;
  let tag: unknown;
  if (options !== undefined) {
    const { retain: retainOption } = options;
    if (retainOption !== undefined && typeof retainOption !== 'boolean') throw invalid('Invalid MQTT retain flag');
    if (retainOption === true && !retainAvailable) throw invalid('Broker does not support retained messages');
    retain = retainOption === true;
    ({ properties, propertyBytes } = capturedProperties(options));
    // A text payload is valid UTF-8 already. A byte payload marked as UTF-8 is checked once here.
    if (properties?.payloadFormatIndicator === 1 && typeof payload !== 'string') {
      try {
        utf8Check.decode(bytes);
      } catch {
        throw invalid('MQTT publish payload is not valid UTF-8');
      }
    }
    ({ tag } = options);
  }
  // The QoS 2 exchange needs its level. Building the publication with it saves a second object in publish.
  const publication: OutgoingPublication =
    qos === 2
      ? { topic, topicBytes, payload: bytes, payloadBytes, retain, properties, propertyBytes, qos }
      : { topic, topicBytes, payload: bytes, payloadBytes, retain, properties, propertyBytes };
  if (tag !== undefined) publication.tag = validTag(tag, qos);
  return publication;
}
