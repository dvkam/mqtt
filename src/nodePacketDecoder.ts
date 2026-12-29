import { PacketFramer, type FramerOptions } from './packetFramer.ts';

function nodeAllocation(size: number): Buffer<ArrayBuffer> {
  return Buffer.allocUnsafeSlow(size);
}

/** The framer on Node: payloads and byte properties are views of one unpooled Buffer per packet. */
export class NodePacketDecoder extends PacketFramer {
  constructor(options: Omit<FramerOptions, 'allocate'>) {
    // Read each option by name, as the decoder did before it had a base class.
    super({ maxPacketBytes: options.maxPacketBytes, onPacket: options.onPacket }, nodeAllocation);
  }
}
