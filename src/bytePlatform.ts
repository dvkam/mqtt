import type { FramerOptions, PacketFramer } from './packetFramer.js';

/** The platform supplies the allocator, so the core passes only the limit and the packet sink. */
export type FramerFactoryOptions = Omit<FramerOptions, 'allocate'>;

/**
 * The core imports no platform, so it bundles for Node and for a browser. Each platform supplies its own framing
 * and payload type.
 */
export interface BytePlatform<Bytes extends Uint8Array> {
  /** Only a native writer that never exposes or detaches a frame may share storage between writes. */
  readonly publicationFrames?: () => (size: number) => Uint8Array<ArrayBuffer>;
  /** Create the framer for one connection. */
  readonly framer: (options: FramerFactoryOptions) => PacketFramer;
  /** View a decoded payload or byte property as `Bytes` without copying. */
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `bytes` returns the memory of `value` as `Bytes`, and the application receives it as its own writable payload (the handlers in test/types/public-client-types.ts fill it). A read-only parameter type would be false for bytes that are handed on as writable.
  readonly bytes: (value: Uint8Array) => Bytes;
}
