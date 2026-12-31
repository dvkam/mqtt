import { decodeAcknowledgment, decodeFramedPacket, type FramedPacket } from './wireCodec.ts';
import { MqttError, PacketLimitError } from './mqttError.ts';
import { brokerPacketDirectionError, ProtocolInputError } from './protocolInputError.ts';
import type { ReadonlyBytes } from './util/bytes.js';

export const DEFAULT_MAX_PACKET_BYTES = 1024 * 1024;

const packetNames = [
  'reserved',
  'connect',
  'connack',
  'publish',
  'puback',
  'pubrec',
  'pubrel',
  'pubcomp',
  'subscribe',
  'suback',
  'unsubscribe',
  'unsuback',
  'pingreq',
  'pingresp',
  'disconnect',
  'auth',
] as const;

/** MQTT 5 section 2.1.3. Reject reserved flag bits as soon as the first byte arrives. */
function validateFixedHeader(header: number): void {
  const type = header >>> 4;
  const flags = header & 15;
  if (type === 3) {
    if ((flags & 6) === 6) throw new ProtocolInputError('Packet must not have both QoS bits set to 1', 0x81);
    // MQTT-3.3.1-2: a QoS 0 PUBLISH has DUP 0. Before the portable parse, mqtt-packet delivered it.
    if ((flags & 0x0e) === 0x08) throw new ProtocolInputError('Invalid MQTT PUBLISH DUP flag for QoS 0', 0x81);
    return;
  }
  if (type === 0) throw new ProtocolInputError('Not supported', 0x81);
  const required = type === 6 || type === 8 || type === 10 ? 2 : 0;
  if (flags !== required)
    throw new ProtocolInputError('Invalid header flag bits, must be 0x' + required + ' for ' + packetNames[type] + ' packet', 0x81);
  if (type === 1 || type === 8 || type === 10 || type === 12) throw brokerPacketDirectionError(packetNames[type]);
}

/**
 * Allocate one packet region of exactly `size` bytes. The framer fills it and decodes it, and the payload and byte
 * properties it delivers are views of it. Return fresh memory that the allocator never hands out again: a pooled or
 * shared region would let a later packet overwrite a payload already delivered. If the allocator stops the framer, the
 * framer discards the region and fails with the stop reason.
 */
export type PacketAllocator = (size: number) => Uint8Array<ArrayBuffer>;

export type FramerOptions = Readonly<{
  maxPacketBytes?: number;
  /** Defaults to `new Uint8Array(size)`. The Node decoder passes an unpooled Node allocation. */
  allocate?: PacketAllocator;
  onPacket: (packet: FramedPacket) => void;
}>;

function plainAllocation(size: number): Uint8Array<ArrayBuffer> {
  return new Uint8Array(size);
}

/**
 * Frames broker packets from byte chunks of any size, checks each fixed header on its first byte, bounds each packet by
 * `maxPacketBytes` before decoding it with the codec. Only a short acknowledgment can skip assembly. It uses no Node API.
 */
export class PacketFramer {
  private readonly assembleAll: boolean;
  private readonly onPacket: FramerOptions['onPacket'];
  private readonly allocate: PacketAllocator;
  readonly maxPacketBytes: number;
  private header: number | undefined;
  private lengthValue = 0;
  private lengthCount = 0;
  private remainder: Uint8Array<ArrayBuffer> | undefined;
  private offset = 0;
  private failure: Error | undefined;
  private ended = false;
  private pushing = false;

  constructor(options: FramerOptions, platformAllocate: PacketAllocator = plainAllocation) {
    const { maxPacketBytes: capacity = DEFAULT_MAX_PACKET_BYTES } = options;
    if (!Number.isInteger(capacity) || capacity < 2 || capacity > 268_435_460) {
      throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT packet capacity must be an integer from 2 to 268435460');
    }
    this.maxPacketBytes = capacity;
    this.onPacket = options.onPacket;
    const { allocate } = options;
    this.allocate = allocate ?? platformAllocate;
    // An injected allocator observes every admitted packet and can stop the framer.
    this.assembleAll = allocate !== undefined;
  }

  push(bytes: ReadonlyBytes): void {
    this.assertOpen();
    if (this.ended) throw new Error('MQTT decoder has ended');
    if (this.pushing) throw this.reject(new MqttError('ERR_MQTT_TRANSPORT', 'MQTT decoder input is reentrant'));
    this.pushing = true;
    try {
      let index = 0;
      while (index < bytes.length) {
        if (this.remainder) {
          const count = Math.min(this.remainder.length - this.offset, bytes.length - index);
          const part =
            index === 0 && count === bytes.length && bytes.byteLength === count ? bytes : bytes.subarray(index, index + count);
          this.remainder.set(part, this.offset);
          // A view never yields more bytes than it holds, so only the bytes that arrived fill the packet.
          this.offset += part.length;
          index += count;
          this.flush();
          continue;
        }
        const digit = bytes[index++];
        // The loop condition proved that index is inside bytes. A byte view yields undefined only past its end, where nothing is left to read.
        if (digit === undefined) break;
        if (this.header === undefined) {
          this.header = digit;
          validateFixedHeader(digit);
          continue;
        }
        const { header } = this;
        const count = this.lengthCount;
        if (digit & 128) {
          if (count === 3) throw new ProtocolInputError('Malformed MQTT Remaining Length', 0x81);
          this.lengthValue += (digit & 127) << (count * 7);
          this.lengthCount = count + 1;
          continue;
        }
        if (digit === 0 && count > 0) throw new ProtocolInputError('Non-canonical MQTT Remaining Length', 0x81);
        const remainingLength = count === 0 ? digit : this.lengthValue + (digit << (count * 7));
        const lengthCount = count + 1;
        this.lengthValue = 0;
        const size = 1 + lengthCount + remainingLength;
        if (size > this.maxPacketBytes) throw new PacketLimitError();
        // These bodies contain only numbers. No view of the input chunk reaches the packet listener.
        if (
          !this.assembleAll &&
          (header === 0x40 || header === 0x50 || header === 0x62 || header === 0x70) &&
          (remainingLength === 2 || remainingLength === 3) &&
          index + remainingLength <= bytes.length
        ) {
          const high = bytes[index];
          const low = bytes[index + 1];
          const code = remainingLength === 2 ? 0 : bytes[index + 2];
          if (high !== undefined && low !== undefined && code !== undefined) {
            index += remainingLength;
            this.lengthCount = 0;
            this.header = undefined;
            this.assertOpen();
            this.onPacket(decodeAcknowledgment(header, high * 256 + low, code));
            this.assertOpen();
            continue;
          }
        }
        const region = this.allocate(size - 1);
        // The allocator is caller code and can stop the framer.
        this.assertOpen();
        if (region.length !== size - 1) throw new RangeError('MQTT packet allocator returned the wrong size');
        // The packet body starts at `lengthCount`. The application can read the bytes before it through `payload.buffer`,
        // and an allocator may return memory that still holds earlier data. So write the Remaining Length there.
        for (let i = 0, rest = remainingLength; i < lengthCount; i++, rest >>>= 7)
          region[i] = i + 1 < lengthCount ? (rest & 127) | 128 : rest;
        this.remainder = region;
        this.lengthCount = lengthCount;
        this.offset = lengthCount;
        if (remainingLength === 0) this.flush();
      }
    } catch (reason) {
      throw this.reject(reason);
    } finally {
      this.pushing = false;
    }
  }

  finish(): void {
    this.assertOpen();
    if (this.pushing) throw this.reject(new MqttError('ERR_MQTT_TRANSPORT', 'MQTT decoder completion is reentrant'));
    if (this.header !== undefined) throw this.reject(new MqttError('ERR_MQTT_TRANSPORT', 'Truncated MQTT packet at end of input'));
    this.ended = true;
  }

  stop(reason: Readonly<Error>): void {
    this.reject(reason);
  }

  private flush(): void {
    if (this.header === undefined || !this.remainder || this.offset !== this.remainder.length) return;
    const completed = this.remainder;
    const header = this.header;
    const bodyStart = this.lengthCount;
    this.remainder = undefined;
    this.offset = 0;
    this.header = undefined;
    this.lengthValue = 0;
    this.lengthCount = 0;
    this.assertOpen();
    this.onPacket(decodeFramedPacket(header, completed, bodyStart));
    this.assertOpen();
  }

  private assertOpen(): void {
    if (this.failure) throw this.failure;
  }

  private reject(reason: unknown): Error {
    this.failure ??= reason instanceof Error ? reason : new Error('MQTT decode failed', { cause: reason });
    this.remainder = undefined;
    return this.failure;
  }
}
