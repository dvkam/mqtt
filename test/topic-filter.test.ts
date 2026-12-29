import { describe, expect, test } from 'vitest';
import { encodePacket, PacketDecoder } from '../src/codec.js';
import { validateTopic } from '../src/util/validateTopic.js';

describe('topic filter wildcards', () => {
  test.each(['#', '+/tennis/#', 'sport/+', '/+//+/'])('accepts %s', (filter) => {
    expect(validateTopic(filter)).toBe(true);
  });

  test.each(['', 'sport+', 'sport/#/score', 'sport/++', 'sport/#/#'])('rejects %s', (filter) => {
    expect(validateTopic(filter)).toBe(false);
  });
});

describe('MQTT topic filter strings', () => {
  test.each([
    ['NUL', 'a\u0000b'],
    ['lone high surrogate', '\uD800'],
    ['lone low surrogate', '\uDC00'],
    ['unpaired high surrogate before text', '\uD800a'],
    ['ASCII above the byte limit', 'a'.repeat(65_536)],
    ['multibyte text above the byte limit', 'é'.repeat(32_768)],
    ['three-byte text above the byte limit', '€'.repeat(21_846)],
    ['astral text above the byte limit', '😀'.repeat(16_384)],
  ])('rejects %s', (_name, filter) => {
    expect(validateTopic(filter)).toBe(false);
  });

  test.each([
    ['ASCII at the byte limit', 'a'.repeat(65_535)],
    ['multibyte text at the byte limit', 'é'.repeat(32_767) + 'a'],
    ['three-byte text at the byte limit', '€'.repeat(21_845)],
    ['astral text at the byte limit', '😀'.repeat(16_383) + 'abc'],
    ['valid surrogate pair', 'a😀/+/b/#'],
    ['UTF-8 byte-order mark as topic text', '\uFEFFtopic'],
    ['root separator', '/'],
  ])('accepts %s', (_name, filter) => {
    expect(validateTopic(filter)).toBe(true);
  });

  test.each(['subscribe', 'unsubscribe'] as const)('the %s encoder checks every filter and preserves the list', (cmd) => {
    const topics = Object.freeze(['valid/+', 'a\u0000b', 'later/#']);
    expect(() => encodePacket({ cmd, messageId: 1, topics })).toThrow('Invalid MQTT UTF-8 string');
    expect(topics).toEqual(['valid/+', 'a\u0000b', 'later/#']);
    expect(() => encodePacket({ cmd, messageId: 1, topics: [] })).toThrow('Empty ' + cmd.toUpperCase());
    const limit = 'é'.repeat(32_767) + 'a';
    const bytes = encodePacket({ cmd, messageId: 1, topics: [limit] });
    expect(new PacketDecoder().push(bytes)).toMatchObject([{ cmd, topics: [limit] }]);
  });
});

// The client checks a filter before it takes a Packet Identifier. A filter that only the encoder refuses would end the session.
test('the validator and the SUBSCRIBE encoder accept the same filters', () => {
  const levels = ['$share', 'g', '', '+', '#', 'a+'];
  let filters = levels;
  const disagreements: string[] = [];
  let accepted = 0;
  for (let depth = 1; depth <= 5; depth++) {
    for (const filter of filters) {
      let encodes = true;
      try {
        encodePacket({ cmd: 'subscribe', messageId: 1, topics: [filter] }, { sharedSubscriptions: true });
      } catch {
        encodes = false;
      }
      if (encodes) accepted++;
      if (validateTopic(filter) !== encodes) disagreements.push(filter);
    }
    filters = filters.flatMap((filter) => levels.map((level) => filter + '/' + level));
  }
  expect(disagreements).toEqual([]);
  expect(accepted).toBeGreaterThan(100);
});
