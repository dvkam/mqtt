import type { BytePlatform } from './bytePlatform.js';
import { nodeBytes } from './nodeMessage.js';
import { NodePacketDecoder } from './nodePacketDecoder.js';

/** Node delivers byte fields as views of one unpooled Buffer per packet. */
export const nodePlatform: BytePlatform<Buffer> = {
  framer: (options) => new NodePacketDecoder(options),
  bytes: nodeBytes,
};

/** The socket can keep a view until its write completes. Each byte belongs to just one frame, even after rollover. */
export function publicationFrames() {
  let slab: ArrayBuffer | undefined;
  let offset = 0;
  return (size: number) => {
    // V8 stores small arrays inline. Limit larger views to a quarter of the slab to bound the unused tail.
    if (size <= 64 || size > 1024) return new Uint8Array(size);
    if (slab === undefined || offset + size > slab.byteLength) {
      slab = new ArrayBuffer(4096);
      offset = 0;
    }
    const frame = new Uint8Array(slab, offset, size);
    offset += size;
    return frame;
  };
}
