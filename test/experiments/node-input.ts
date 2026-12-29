import { inboundPacketListener } from '../../src/inboundPackets.js';
import { nodePlatform } from '../../src/nodePlatform.js';
import { PacketInput } from '../../src/packetInput.js';

/** Exercise the Node client's byte ownership rules without opening a socket. */
export class NodePacketInput extends PacketInput<Buffer> {
  constructor(maxPacketBytes?: number) {
    super(maxPacketBytes, nodePlatform);
  }
}

export function nodePacketListener(onPacket: Parameters<typeof inboundPacketListener<Buffer>>[0]) {
  return inboundPacketListener(onPacket, nodePlatform.bytes);
}
