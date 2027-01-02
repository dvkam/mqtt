import { Buffer } from 'buffer';
import mqtt from 'mqtt-packet';
import { mqtt_opts_v5, mqtt_pkt_ctx } from 'u8-mqtt-packet';
import { decode, encode } from './node_modules/opifex/codec.ts';
import { PacketNameByType } from './node_modules/opifex/PacketType.ts';
import { PacketDecoder, encodePacket } from '../../dist/codec.js';

const v5 = { protocolVersion: 5 };
const u8 = mqtt_pkt_ctx(5, mqtt_opts_v5);
const opifex = { protocolLevel: 5, maxIncomingPacketSize: 1048576, maxOutgoingPacketSize: 1048576 };

// A grouped key has already lost its position relative to other keys. Never reconstruct it from the test vector.
function pairs(grouped) {
  if (grouped === undefined) return undefined;
  const result = [];
  for (const [key, values] of Object.entries(grouped)) {
    if (Array.isArray(values)) {
      for (const value of values) result.push([key, value]);
    } else result.push([key, values]);
  }
  return result;
}

function shape(cmd, packet, messageId, reason, data, users, identifiers) {
  if (cmd === 'pingreq' || cmd === 'pingresp') return { cmd };
  if (cmd !== 'publish') return { cmd, messageId, reasonCode: Number(reason ?? 0) };
  return {
    cmd,
    topic: packet.topic,
    payload: packet.payload,
    retain: packet.retain,
    qos: packet.qos || undefined,
    dup: packet.qos ? packet.dup : undefined,
    messageId,
    correlationData: data,
    userProperties: users,
    subscriptionIdentifiers: typeof identifiers === 'number' ? [identifiers] : identifiers,
  };
}

function mqttDecoder() {
  const parser = mqtt.parser(v5);
  let result;
  parser.on('error', (error) => {
    throw error;
  });
  parser.on('packet', (packet) => {
    if (result !== undefined) throw new Error('More than one packet');
    result = packet;
  });
  return (bytes) => {
    result = undefined;
    parser.parse(bytes);
    return result;
  };
}

function single(packets) {
  if (packets.length > 1) throw new Error('More than one packet');
  return packets[0];
}

export const codecs = {
  portable: {
    bytes: Uint8Array,
    decoder(limit) {
      const decoder = new PacketDecoder({ maxPacketBytes: limit });
      return (bytes) => single(decoder.push(bytes));
    },
    adapt: (packet) => packet,
    encode: (packet) => encodePacket(packet),
  },
  mqttPacket: {
    bytes: Buffer,
    decoder: mqttDecoder,
    adapt(packet) {
      const props = packet.properties;
      return shape(
        packet.cmd,
        packet,
        packet.messageId,
        packet.reasonCode,
        props?.correlationData,
        pairs(props?.userProperties),
        props?.subscriptionIdentifier,
      );
    },
    encode: (packet) => mqtt.generate(packet, v5),
    write: (packet, sink) => mqtt.writeToStream(packet, sink, v5),
  },
  u8: {
    bytes: Uint8Array,
    decoder() {
      const stream = u8.mqtt_stream();
      return (bytes) => single(stream.decode(bytes));
    },
    adapt(packet) {
      const props = packet.props;
      return shape(
        packet.type,
        packet,
        packet.pkt_id,
        packet.reason,
        props?.correlation_data,
        pairs(props?.user_properties),
        props?.subscription_identifier,
      );
    },
    encode: (packet) => u8.encode_pkt(packet.type, packet),
  },
  opifex: {
    bytes: Uint8Array,
    contiguous: true,
    decoder(limit = opifex.maxIncomingPacketSize) {
      const options = { ...opifex, maxIncomingPacketSize: limit };
      return (bytes) => decode(bytes, options);
    },
    adapt(packet) {
      const props = packet.properties;
      return shape(
        packet.type === 13 ? 'pingresp' : PacketNameByType[packet.type],
        packet,
        packet.id,
        packet.reasonCode,
        props?.correlationData,
        props?.userProperty,
        props?.subscriptionIdentifiers,
      );
    },
    encode: (packet) => encode(packet, opifex),
  },
};
