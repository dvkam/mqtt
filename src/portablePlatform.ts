import type { BytePlatform } from './bytePlatform.js';
import { PacketFramer } from './packetFramer.js';

/** Frames into plain Uint8Arrays and delivers them as they are. Uses no Node API, so a browser bundle can include it. */
export const portablePlatform: BytePlatform<Uint8Array> = {
  framer: (options) => new PacketFramer(options),
  bytes: (value) => value,
};

/** The socket can keep a view until its write completes. Each byte belongs to just one frame, even after rollover. */
export function publicationFrames() {
  let slab: ArrayBuffer | undefined;
  let offset = 0;
  return (size: number) => {
    // Limit views to a quarter of the slab to bound the unused tail.
    if (size === 0 || size > 1024) return new Uint8Array(size);
    if (slab === undefined || offset + size > 4096) {
      slab = new ArrayBuffer(4096);
      offset = 0;
    }
    offset += size;
    return new Uint8Array(slab, offset - size, size);
  };
}
