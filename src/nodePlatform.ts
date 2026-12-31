import type { BytePlatform } from './bytePlatform.js';
import { nodeBytes } from './nodeMessage.js';
import { NodePacketDecoder } from './nodePacketDecoder.js';

export { publicationFrames } from './portablePlatform.js';

/** Node delivers byte fields as views of one unpooled Buffer per packet. */
export const nodePlatform: BytePlatform<Buffer> = {
  framer: (options) => new NodePacketDecoder(options),
  bytes: nodeBytes,
};
