import { expect, test } from 'vitest';
import { PacketDecoder } from '../src/codec.js';
import { PacketFramer } from '../src/packetFramer.js';
import { decodeFramedPacket } from '../src/wireCodec.js';
import { decodeUtf8, readProperties } from '../src/wireProperties.js';

// A byte view whose `length` claims more bytes than it holds. No real view does that. It is the only input that reaches
// the checks that follow a proved bound in the decoders, so these tests pin that each one stops or rejects instead of
// reading a missing byte as a value.
function overlong(bytes: readonly number[], extra: number): Uint8Array {
  const view = Uint8Array.from(bytes);
  Object.defineProperty(view, 'length', { value: view.length + extra });
  return view;
}

test('the framer stops at the last real byte of a view that claims more', () => {
  const commands: string[] = [];
  const framer = new PacketFramer({
    onPacket(packet: Readonly<{ cmd: string }>) {
      commands.push(packet.cmd);
    },
  });
  framer.push(overlong([0xd0, 0], 3));
  expect(commands).toEqual(['pingresp']);
});

test('the framer delivers no packet for a header whose length byte is not there', () => {
  const commands: string[] = [];
  const framer = new PacketFramer({
    onPacket(packet: Readonly<{ cmd: string }>) {
      commands.push(packet.cmd);
    },
  });
  framer.push(overlong([0xd0], 1));
  expect(commands).toEqual([]);
  expect(() => {
    framer.finish();
  }).toThrow('Truncated MQTT packet at end of input');
});

test('the portable decoder stops at the last real byte of a view that claims more', () => {
  expect(new PacketDecoder().push(overlong([0xd0, 0], 3))).toEqual([{ cmd: 'pingresp' }]);
});

test('the packet reader rejects a read past the last real byte', () => {
  expect(() => decodeFramedPacket(0x40, overlong([2, 0, 1], 3))).toThrow('Truncated MQTT field');
});

test('the property section rejects a one-byte value that is not there', () => {
  // Property length 2, then Maximum QoS (0x24) without its value.
  expect(() => readProperties(overlong([2, 0x24], 1), 0, 'connack')).toThrow('Truncated MQTT CONNACK property');
});

test('the property section rejects a two-byte value that is not there', () => {
  // Property length 3, then Receive Maximum (0x21) without its two bytes.
  expect(() => readProperties(overlong([3, 0x21], 2), 0, 'connack')).toThrow('Truncated MQTT CONNACK property');
});

test('the property section rejects a two-byte value with one byte missing', () => {
  // Property length 3, then Receive Maximum (0x21) with the first of its two bytes.
  expect(() => readProperties(overlong([3, 0x21, 7], 1), 0, 'connack')).toThrow('Truncated MQTT CONNACK property');
});

test('decodeUtf8 rejects a range that ends past the bytes', () => {
  expect(decodeUtf8(Uint8Array.of(0x61), 0, 2)).toBeUndefined();
});

test('the framer does not complete a packet with bytes that a view claims and does not hold', () => {
  const commands: string[] = [];
  const framer = new PacketFramer({
    onPacket(packet: Readonly<{ cmd: string }>) {
      commands.push(packet.cmd);
    },
  });
  // PUBLISH with Remaining Length 4, of which two bytes arrived.
  framer.push(overlong([0x30, 4, 0, 1], 3));
  expect(commands).toEqual([]);
  expect(() => {
    framer.finish();
  }).toThrow('Truncated MQTT packet at end of input');
});

test('the portable decoder does not complete a frame with bytes that a view claims and does not hold', () => {
  const decoder = new PacketDecoder();
  expect(decoder.push(overlong([0x30, 4, 0, 1], 3))).toEqual([]);
  expect(() => {
    decoder.finish();
  }).toThrow('Truncated MQTT packet at end of input');
});

test('a short acknowledgment waits for the reason byte even when the view overstates its length', () => {
  const commands: string[] = [];
  const framer = new PacketFramer({
    onPacket(packet: Readonly<{ cmd: string }>) {
      commands.push(packet.cmd);
    },
  });
  framer.push(overlong([0x40, 3, 0, 1], 1));
  expect(commands).toEqual([]);
  framer.push(Uint8Array.of(16));
  expect(commands).toEqual(['puback']);
  framer.finish();
});
