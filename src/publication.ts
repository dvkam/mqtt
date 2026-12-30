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
  if (publishSize(topicBytes, 3 * text.length, propertyBytes, qos) <= packetLimit) return capacityExceeded();
  const size = publishSize(topicBytes, utf8Length(text, packetLimit), propertyBytes, qos);
  return size > packetLimit ? oversizedPacket() : capacityExceeded();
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
): { properties: PublicationProperties | undefined; propertyBytes: number } {
  let size = 0;
  let format: 1 | undefined;
  if (payloadFormatIndicator !== undefined) {
    if (payloadFormatIndicator !== 0 && payloadFormatIndicator !== 1) throw invalid('Invalid MQTT Payload Format Indicator');
    // MQTT 5 section 3.3.2.3.2: 0 is equivalent to omitting the property.
    if (payloadFormatIndicator === 1) {
      format = 1;
      size += 2;
    }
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
  if (size === 0) return emptyProperties;
  return {
    properties: {
      payloadFormatIndicator: format,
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
  if (typeof payload === 'string') {
    if (loneSurrogate.test(payload)) throw invalid('MQTT publish payload is not well-formed UTF-16');
    // Each code unit encodes to at least one byte, so a longer string cannot pass admission.
    if (payload.length > packetLimit) throw oversizedPacket();
    if (payload.length > maxBytes) throw oversizedText(topicBytes ?? utf8Length(topic), payload, options, packetLimit, qos);
    bytes = payloadEncoder.encode(payload);
  } else if (isBytes(payload)) bytes = payload;
  else throw invalid('MQTT publish payload must be a string or a Uint8Array');
  const payloadBytes = ownByteLength(bytes);
  if (options === undefined) {
    if (qos === 2)
      return { topic, topicBytes, payload: bytes, payloadBytes, retain: false, properties: undefined, propertyBytes: 1, qos };
    return { topic, topicBytes, payload: bytes, payloadBytes, retain: false, properties: undefined, propertyBytes: 1 };
  }
  const { retain } = options;
  if (retain !== undefined && typeof retain !== 'boolean') throw invalid('Invalid MQTT retain flag');
  if (retain === true && !retainAvailable) throw invalid('Broker does not support retained messages');
  const { properties, propertyBytes } = capturedProperties(options);
  // A text payload is valid UTF-8 already. A byte payload marked as UTF-8 is checked once here.
  if (properties?.payloadFormatIndicator === 1 && typeof payload !== 'string') {
    try {
      utf8Check.decode(bytes);
    } catch {
      throw invalid('MQTT publish payload is not valid UTF-8');
    }
  }
  // The QoS 2 exchange needs its level. Building the publication with it saves a second object in publish.
  const publication: OutgoingPublication =
    qos === 2
      ? { topic, topicBytes, payload: bytes, payloadBytes, retain: retain === true, properties, propertyBytes, qos }
      : { topic, topicBytes, payload: bytes, payloadBytes, retain: retain === true, properties, propertyBytes };
  const { tag } = options;
  if (tag !== undefined) publication.tag = validTag(tag, qos);
  return publication;
}
