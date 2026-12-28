// Fixed MQTT 5 bytes. No encoder under test supplies input to a decoder.
export const vectors = {
  pingresp: 'd000',
  pingreq: 'c000',
  publish: '30800100016100' + '00'.repeat(124),
  correlation: '320f000161000705090002cafe01020304',
  emptyFirst: '30110001610d2600016b00002600016b000176',
  interleaved: '3018000161142600016b0000260001780001612600016b000176',
  identifiers: '3008000161040b010b02',
  disconnectWill: 'e00104',
  puback: '40020001',
};

export const invalid = {
  longZero: 'd08000',
  longFour: '3084800000016100',
  fifthDigit: 'd08080808000',
  badTopic: '30040001c000',
  nulTopic: '300400010000',
  wrongProperty: '300700016103210001',
  repeatedFormat: '30080001610401000101',
  zeroIdentifier: '3006000161020b00',
  badReason: '400400018400',
};

// AUTH with an omitted success code is valid MQTT 5, outside the public codec profile.
export const auth = 'f000';

const empty = { cmd: 'publish', topic: 'a', payload: new Uint8Array(), retain: false };
export const expected = {
  pingresp: { cmd: 'pingresp' },
  pingreq: { cmd: 'pingreq' },
  publish: { ...empty, payload: new Uint8Array(124) },
  correlation: {
    ...empty,
    qos: 1,
    dup: false,
    messageId: 7,
    correlationData: Uint8Array.of(0xca, 0xfe),
    payload: Uint8Array.of(1, 2, 3, 4),
  },
  emptyFirst: {
    ...empty,
    userProperties: [
      ['k', ''],
      ['k', 'v'],
    ],
  },
  interleaved: {
    ...empty,
    userProperties: [
      ['k', ''],
      ['x', 'a'],
      ['k', 'v'],
    ],
  },
  identifiers: { ...empty, subscriptionIdentifiers: [1, 2] },
  disconnectWill: { cmd: 'disconnect', reasonCode: 4 },
  puback: { cmd: 'puback', messageId: 1, reasonCode: 0 },
};
