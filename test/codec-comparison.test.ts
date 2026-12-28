import { expect, test } from 'vitest';
import { PacketDecoder } from '../src/codec.js';
import { auth, expected, invalid, vectors } from './experiments/codec-vectors.js';

const packets = new Map(Object.entries(expected));

test.each(Object.entries(vectors))('the comparison packet %s survives every split', (name, hex) => {
  const bytes = Buffer.from(hex, 'hex');
  const packet = packets.get(name);
  expect(new PacketDecoder().push(bytes)).toEqual([packet]);
  for (let split = 1; split < bytes.length; split++) {
    const decoder = new PacketDecoder();
    expect(decoder.push(bytes.subarray(0, split))).toEqual([]);
    expect(decoder.push(bytes.subarray(split))).toEqual([packet]);
    decoder.finish();
  }
});

test.each(Object.entries({ ...invalid, auth }))('the public codec rejects the comparison input %s', (_name, hex) => {
  expect(() => new PacketDecoder().push(Buffer.from(hex, 'hex'))).toThrow(/MQTT|PUBACK/u);
});

test('the 131-byte PUBLISH exceeds a 130-byte budget before the body arrives', () => {
  const decoder = new PacketDecoder({ maxPacketBytes: 130 });
  expect(() => decoder.push(Uint8Array.of(0x30, 0x80, 0x01))).toThrow('allocation limit');
});

test('neither decoded binary field follows changes to the input', () => {
  const input = Buffer.from(vectors.correlation, 'hex');
  const packet = new PacketDecoder().push(input);
  input.fill(0);
  expect(packet).toEqual([expected.correlation]);
});
