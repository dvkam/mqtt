import type { MessageProperties } from './messageProperties.js';
import type { UserProperty } from './wireProperties.js';
import { copyBinaryData, maxBinaryBytes, type ReadonlyBytes, type ReadonlyDeep } from './util/bytes.js';
import { validateMqttString, validateTopicName } from './util/validateTopic.js';

/**
 * A message that the broker publishes after the connection ended without a normal DISCONNECT. The broker does not publish
 * it when a new connection resumes the session before `delayInterval` has passed.
 */
export interface WillMessage<Payload extends string | Uint8Array = Uint8Array> extends Omit<
  MessageProperties,
  'subscriptionIdentifiers'
> {
  /** The topic that the broker publishes it to, without wildcards. */
  topic: string;
  /** The content. A string is sent as UTF-8. */
  payload: Payload;
  /** The QoS that the broker publishes it with. Defaults to 0. */
  qos?: 0 | 1 | 2;
  /** Whether the broker keeps it as the retained message of the topic. Defaults to false. */
  retain?: boolean;
  /**
   * How many seconds the broker waits before it publishes the message. It does not wait past the end of the MQTT session.
   * Defaults to 0.
   */
  delayInterval?: number;
}

/** The Will that a client sends in CONNECT. Its payload is a string or bytes. */
export type WillOptions = WillMessage<string | Uint8Array>;

const willEncoder = new TextEncoder();
const willDecoder = new TextDecoder('utf-8', { fatal: true });

function copyBytes(value: unknown, field: string): Uint8Array<ArrayBuffer> {
  const copy = copyBinaryData(value);
  if (copy === 'not bytes') throw new TypeError('MQTT Will ' + field + ' must be a Uint8Array');
  if (copy === 'too long') throw new RangeError('MQTT Will ' + field + ' exceeds 65,535 bytes');
  return copy;
}

function copyUserProperty(value: unknown): UserProperty {
  if (!Array.isArray(value) || value.length !== 2) throw new TypeError('Invalid MQTT Will User Property');
  const pair: readonly unknown[] = value;
  const [key, content] = pair;
  if (typeof key !== 'string' || typeof content !== 'string' || !validateMqttString(key) || !validateMqttString(content))
    throw new TypeError('Invalid MQTT Will User Property');
  return [key, content];
}

function optionalSeconds(value: unknown, field: string): number | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'number' || !Number.isInteger(value) || value < 0 || value > 0xffff_ffff)
    throw new RangeError('Invalid MQTT Will ' + field);
  return value;
}

export function validateWillPayload(payload: ReadonlyBytes, format: 0 | 1 | undefined): void {
  if (format !== 1) return;
  try {
    willDecoder.decode(payload);
  } catch {
    throw new Error('Invalid MQTT Will UTF-8 payload');
  }
}

type RuntimeWill = Readonly<Partial<Record<keyof WillOptions, unknown>>>;

/** Read each user-owned field once before validating and copying the values used on the wire. */
export function captureWill(options: ReadonlyDeep<WillOptions> | undefined, textPayload = true): WillMessage | undefined {
  if (options === undefined) return undefined;
  return validateWill(options, textPayload);
}

function validateWill(input: RuntimeWill, textPayload: boolean): WillMessage {
  const {
    topic,
    payload,
    qos,
    retain,
    delayInterval,
    messageExpiryInterval,
    payloadFormatIndicator,
    contentType,
    responseTopic,
    correlationData,
    userProperties,
    ...extraFields
  } = input;
  // `checkOptionNames` would add its walk through the prototypes to the codec, which also encodes a Will.
  // The type makes the compiler report a Will option that this function does not take.
  const unknown: Readonly<Partial<Record<keyof WillOptions, never>>> = extraFields;
  for (const [name, value] of Object.entries<unknown>(unknown))
    if (value !== undefined) throw new Error('Unknown MQTT will option ' + JSON.stringify(name.slice(0, 64)));
  if (typeof topic !== 'string' || !validateTopicName(topic)) throw new Error('Invalid MQTT Will topic');
  if (qos !== undefined && qos !== 0 && qos !== 1 && qos !== 2) throw new RangeError('Invalid MQTT Will QoS');
  if (retain !== undefined && typeof retain !== 'boolean') throw new TypeError('Invalid MQTT Will Retain flag');
  if (payloadFormatIndicator !== undefined && payloadFormatIndicator !== 0 && payloadFormatIndicator !== 1)
    throw new RangeError('Invalid MQTT Will Payload Format Indicator');
  if (contentType !== undefined && (typeof contentType !== 'string' || !validateMqttString(contentType)))
    throw new TypeError('Invalid MQTT Will Content Type');
  if (responseTopic !== undefined && (typeof responseTopic !== 'string' || !validateTopicName(responseTopic)))
    throw new Error('Invalid MQTT Will Response Topic');
  if (textPayload && typeof payload === 'string' && payload.length > maxBinaryBytes)
    throw new RangeError('MQTT Will payload exceeds 65,535 bytes');
  const bytes = textPayload && typeof payload === 'string' ? willEncoder.encode(payload) : copyBytes(payload, 'payload');
  if (bytes.byteLength > maxBinaryBytes) throw new RangeError('MQTT Will payload exceeds 65,535 bytes');
  validateWillPayload(bytes, payloadFormatIndicator);
  if (userProperties !== undefined && !Array.isArray(userProperties)) throw new TypeError('Invalid MQTT Will User Properties');
  return {
    topic,
    payload: bytes,
    qos,
    retain,
    delayInterval: optionalSeconds(delayInterval, 'Delay Interval'),
    messageExpiryInterval: optionalSeconds(messageExpiryInterval, 'Message Expiry Interval'),
    payloadFormatIndicator,
    contentType,
    responseTopic,
    correlationData: correlationData === undefined ? undefined : copyBytes(correlationData, 'Correlation Data'),
    userProperties: userProperties === undefined ? undefined : Array.from(userProperties, copyUserProperty),
  };
}
