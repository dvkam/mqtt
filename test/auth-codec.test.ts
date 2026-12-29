import { expect, test } from 'vitest';
import { encodePacket, PacketDecoder, type WirePacket } from '../src/codec.js';
import { NodePacketDecoder } from '../src/nodePacketDecoder.js';
import type { ReadonlyBytes, ReadonlyDeep } from '../src/util/bytes.js';

const method = [0x15, 0, 1, 97];
const data = [0x16, 0, 2, 0, 255];
const connect = [0, 4, 77, 81, 84, 84, 5, 2, 0, 0];
const credentials = { authenticationMethod: 'a', authenticationData: Uint8Array.of(0, 255) };
const vectors: [WirePacket, number[]][] = [
  [
    { cmd: 'connect', clientId: 'c', cleanStart: true, keepAlive: 0, ...credentials },
    [0x10, 23, ...connect, 9, ...method, ...data, 0, 1, 99],
  ],
  [{ cmd: 'connack', sessionPresent: false, reasonCode: 0, ...credentials }, [0x20, 12, 0, 0, 9, ...method, ...data]],
  [{ cmd: 'auth', reasonCode: 0, authenticationMethod: 'a' }, [0xf0, 6, 0, 4, ...method]],
  [
    { cmd: 'auth', reasonCode: 0x19, authenticationMethod: 'a', authenticationData: new Uint8Array() },
    [0xf0, 9, 0x19, 7, ...method, 0x16, 0, 0],
  ],
  [
    {
      cmd: 'auth',
      reasonCode: 0x18,
      ...credentials,
      reasonString: 'r',
      userProperties: [
        ['k', ''],
        ['k', 'v'],
      ],
    },
    [0xf0, 28, 0x18, 26, 0x26, 0, 1, 107, 0, 0, 0x26, 0, 1, 107, 0, 1, 118, ...method, ...data, 0x1f, 0, 1, 114],
  ],
];

test.each(vectors)('encodes and decodes every split of %j', (packet: ReadonlyDeep<WirePacket>, bytes: readonly number[]) => {
  const frame = Uint8Array.from(bytes);
  expect(encodePacket(packet)).toEqual(frame);
  for (let split = 0; split <= bytes.length; split++) {
    const decoder = new PacketDecoder({ maxPacketBytes: bytes.length });
    expect([...decoder.push(frame.subarray(0, split)), ...decoder.push(frame.subarray(split))]).toStrictEqual([packet]);
  }
});

test('accepts data before the method and gives the caller independent writable bytes', () => {
  const input = Uint8Array.of(0xf0, 11, 0x18, 9, ...data, ...method);
  const [packet] = new PacketDecoder().push(input);
  let nativeData: ReadonlyBytes | undefined;
  new NodePacketDecoder({
    onPacket(value: ReadonlyDeep<WirePacket>) {
      if (value.cmd === 'auth') nativeData = value.authenticationData;
    },
  }).push(input);
  input.fill(0);
  expect(nativeData).toStrictEqual(Buffer.from([0, 255]));
  if (packet?.cmd !== 'auth' || !packet.authenticationData) throw new Error('Missing Authentication Data');
  expect(packet.authenticationData).toStrictEqual(credentials.authenticationData);
  packet.authenticationData[1] = 3;
  expect(nativeData).toStrictEqual(Buffer.from([0, 255]));
});

const invalid: [string, number[], number][] = [
  ['implicit success without a method', [], 0x82],
  ['missing property length', [0x18], 0x81],
  ['missing method', [0x18, 0], 0x82],
  ['data without method', [0x18, 5, ...data], 0x82],
  ['reserved reason', [0x17, 4, ...method], 0x82],
  ['duplicate method', [0x18, 8, ...method, ...method], 0x82],
  ['duplicate data', [0x18, 14, ...method, ...data, ...data], 0x82],
  ['duplicate reason string', [0, 10, ...method, 0x1f, 0, 0, 0x1f, 0, 0], 0x82],
  ['invalid method UTF-8', [0, 4, 0x15, 0, 1, 255], 0x81],
  ['truncated data', [0, 7, ...method, 0x16, 0, 1], 0x81],
  ['overlong property length', [0, 0x84, 0, ...method], 0x81],
  ['trailing payload', [0, 4, ...method, 0], 0x81],
];
test.each(invalid)('both decoders reject AUTH with %s', (_label, body: readonly number[], reasonCode) => {
  const bytes = Uint8Array.of(0xf0, body.length, ...body);
  for (const decoder of [
    new PacketDecoder(),
    new NodePacketDecoder({
      onPacket: () => {
        throw new Error('Unexpected packet');
      },
    }),
  ])
    expect(() => decoder.push(bytes)).toThrow(expect.objectContaining({ reasonCode }));
});

test('CONNECT and CONNACK reject repeated authentication properties', () => {
  for (const fields of [
    [...method, ...method],
    [...method, ...data, ...data],
  ]) {
    const length = fields.length;
    expect(() => new PacketDecoder().push(Uint8Array.of(0x10, 14 + length, ...connect, length, ...fields, 0, 1, 99))).toThrow(
      'Duplicate MQTT CONNECT property',
    );
    expect(() => new PacketDecoder().push(Uint8Array.of(0x20, 3 + length, 0, 0, length, ...fields))).toThrow(
      'Duplicate MQTT CONNACK property',
    );
  }
});

test('CONNECT data needs a method in either direction of the codec', () => {
  expect(() => encodePacket({ cmd: 'connect', clientId: 'c', authenticationData: new Uint8Array() })).toThrow(
    'Missing MQTT Authentication Method',
  );
  expect(() => new PacketDecoder().push(Uint8Array.of(0x10, 19, ...connect, 5, ...data, 0, 1, 99))).toThrow(
    expect.objectContaining({ reasonCode: 0x82 }),
  );
});

test('the encoder checks JavaScript input and the two-byte field limits', () => {
  const packet = { cmd: 'auth', reasonCode: 0x18, authenticationMethod: 'a' } as const;
  // @ts-expect-error JavaScript can omit a required method.
  expect(() => encodePacket({ cmd: 'auth', reasonCode: 0 })).toThrow('Missing MQTT Authentication Method');
  // @ts-expect-error An array is not an MQTT string.
  expect(() => encodePacket({ ...packet, authenticationMethod: [] })).toThrow('Missing MQTT Authentication Method');
  // @ts-expect-error JavaScript can use a reserved reason.
  expect(() => encodePacket({ ...packet, reasonCode: 1 })).toThrow('Invalid AUTH reason code');
  // @ts-expect-error JavaScript can pass another typed array.
  expect(() => encodePacket({ ...packet, authenticationData: new Uint16Array(1) })).toThrow('Invalid MQTT binary data');
  expect(() => encodePacket({ ...packet, authenticationMethod: 'a\u0000' })).toThrow('Invalid MQTT UTF-8 string');
  expect(() => encodePacket({ ...packet, authenticationMethod: 'é'.repeat(32_768) })).toThrow(RangeError);
  expect(() => encodePacket({ ...packet, authenticationData: new Uint8Array(65_536) })).toThrow(RangeError);
  const bytes = encodePacket({ ...packet, authenticationData: new Uint8Array(65_535) });
  const [decoded] = new PacketDecoder().push(bytes);
  expect(decoded?.cmd === 'auth' && decoded.authenticationData?.length).toBe(65_535);
});
