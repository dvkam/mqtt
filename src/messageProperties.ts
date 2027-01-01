import type { ReceivedMessage } from './session.js';
import type { FramedPacket, UserProperty } from './wireCodec.js';

/** The PUBLISH properties a broker sent. A property the broker left out is an absent key. */
export interface MessageProperties<Bytes extends Uint8Array = Uint8Array> {
  /** 1 says that the payload is UTF-8 text. 0 makes no statement about it. */
  payloadFormatIndicator?: 0 | 1;
  /** How many seconds the message stays valid. The broker subtracts the time that the message waited there. */
  messageExpiryInterval?: number;
  /** What the payload contains, for example a MIME type. */
  contentType?: string;
  /** The topic for a reply. In a received message the sender chose it, so check it before you publish there. */
  responseTopic?: string;
  /** Bytes that tell the sender of a request which reply belongs to it. */
  correlationData?: Bytes;
  /** One identifier for each matching subscription, in wire order. */
  subscriptionIdentifiers?: readonly number[];
  /** Key and value pairs in wire order. A key can repeat. */
  userProperties?: readonly UserProperty[];
}

/** A received QoS 0 PUBLISH. `Bytes` is `Buffer` on Node and `Uint8Array` in the browser. */
export interface PublishMessage<Bytes extends Uint8Array = Uint8Array> extends MessageProperties<Bytes> {
  cmd: 'publish';
  /** The topic that the message was published to. */
  topic: string;
  /** The content of the message. */
  payload: Bytes;
  qos: 0;
  /** QoS 0 has no Packet Identifier. The key is absent, and this lets a handler for every QoS read it. */
  messageId?: never;
  dup: false;
  /** True for a retained message that the broker had stored. With `retainAsPublished` it is the flag of the sender. */
  retain: boolean;
}

/** Build the received message for a decoded PUBLISH at QoS 0, 1 or 2 without an intermediate copy. */
export function publishMessage<Bytes extends Uint8Array>(
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The message keeps the payload and Correlation Data of `packet` without a copy, and the application receives it as its own writable payload (the handlers in test/types/public-client-types.ts fill it). A read-only parameter type would be false for bytes that are handed on as writable.
  packet: Extract<FramedPacket, { cmd: 'publish' }>,
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `bytes` returns the memory of `value` as `Bytes`, and the application receives it as its own writable payload (the handlers in test/types/public-client-types.ts fill it). A read-only parameter type would be false for bytes that are handed on as writable.
  bytes: (value: Uint8Array) => Bytes,
): ReceivedMessage<Bytes> {
  const { topic, retain = false } = packet;
  const payload = bytes(packet.payload);
  const message: ReceivedMessage<Bytes> =
    packet.qos === 1
      ? { cmd: 'publish', topic, payload, qos: 1, messageId: packet.messageId, dup: packet.dup ?? false, retain }
      : packet.qos === 2
        ? { cmd: 'publish', topic, payload, qos: 2, messageId: packet.messageId, dup: packet.dup ?? false, retain }
        : { cmd: 'publish', topic, payload, qos: 0, dup: false, retain };
  if (packet.payloadFormatIndicator !== undefined) message.payloadFormatIndicator = packet.payloadFormatIndicator;
  if (packet.messageExpiryInterval !== undefined) message.messageExpiryInterval = packet.messageExpiryInterval;
  if (packet.contentType !== undefined) message.contentType = packet.contentType;
  if (packet.responseTopic !== undefined) message.responseTopic = packet.responseTopic;
  if (packet.correlationData !== undefined) message.correlationData = bytes(packet.correlationData);
  if (packet.subscriptionIdentifiers !== undefined) message.subscriptionIdentifiers = packet.subscriptionIdentifiers;
  if (packet.userProperties !== undefined) message.userProperties = packet.userProperties;
  return message;
}
