import { parser, type IPublishPacket, type Packet } from 'mqtt-packet';
import { afterEach, expect, test, vi } from 'vitest';
import { encodePacket } from '../src/codec.js';
import { createTransportClient, type ByteInbound, type ByteTransport } from '../src/portableClient.js';
import type { ReadonlyBytes, ReadonlyDeep } from '../src/util/bytes.js';
import * as codec from '../src/wireCodec.js';

// The packet path and the direct path write the same bytes, so only the encoders that run tell them apart.
vi.mock(import('../src/wireCodec.js'), async (original) => {
  const actual = await original();
  return {
    ...actual,
    encodeFrame: vi.fn<typeof actual.encodeFrame>(actual.encodeFrame),
    encodeQosZeroAliasPublish: vi.fn<typeof actual.encodeQosZeroAliasPublish>(actual.encodeQosZeroAliasPublish),
    encodePublishBinding: vi.fn<typeof actual.encodePublishBinding>(actual.encodePublishBinding),
    encodePublishWithBoundAlias: vi.fn<typeof actual.encodePublishWithBoundAlias>(actual.encodePublishWithBoundAlias),
  };
});

afterEach(() => {
  vi.clearAllMocks();
});

const topic = 'sites/example/sensor/temperature';

function packetEncoderCalls() {
  return (
    vi.mocked(codec.encodeFrame).mock.calls.length +
    vi.mocked(codec.encodePublishBinding).mock.calls.length +
    vi.mocked(codec.encodePublishWithBoundAlias).mock.calls.length
  );
}

/** A broker with Topic Alias Maximum 1 that records each PUBLISH. */
function aliasBroker(maximumPacketSize?: number) {
  const published: ReadonlyDeep<IPublishPacket>[] = [];
  const transport: ByteTransport = {
    name: 'direct alias peer',
    async open(inbound: ByteInbound) {
      const decoder = parser({ protocolVersion: 5 });
      decoder.on('packet', (packet: ReadonlyDeep<Packet>) => {
        if (packet.cmd === 'connect')
          inbound.bytes(
            encodePacket({
              cmd: 'connack',
              sessionPresent: false,
              reasonCode: 0,
              topicAliasMaximum: 1,
              ...(maximumPacketSize !== undefined && { maximumPacketSize }),
            }),
          );
        if (packet.cmd === 'publish') published.push(packet);
      });
      return Promise.resolve({
        bufferedBytes: 0,
        async write(bytes: ReadonlyBytes) {
          decoder.parse(Buffer.from(bytes));
          await Promise.resolve();
        },
        async close() {},
      });
    },
  };
  return { transport, published };
}

test('a QoS 0 publish without options binds and uses an alias without a packet object', async () => {
  const { transport, published } = aliasBroker();
  const session = await createTransportClient(transport, { clientId: 'direct-alias', outboundTopicAliasMaximum: 1 }).connect();
  try {
    vi.clearAllMocks();
    await session.publish(topic, 'bind');
    await session.publish(topic, 'compact');
    await session.publish('a/b', new Uint8Array([1, 2]));
    expect(packetEncoderCalls()).toBe(0);
    await session.publish(topic, 'options', { qos: 0 });
    expect(packetEncoderCalls()).toBe(1);
    expect(published.map((packet) => [packet.topic, packet.properties?.topicAlias, packet.payload.toString()])).toEqual([
      [topic, 1, 'bind'],
      ['', 1, 'compact'],
      ['a/b', undefined, '\u0001\u0002'],
      ['', 1, 'options'],
    ]);
  } finally {
    await session.disconnect();
  }
});

test('a binding stays within the largest Remaining Length and the packet limit of the broker', () => {
  const largest = 268_435_455;
  expect(codec.qosZeroBindingFits(7, largest - 13)).toBe(true);
  // A plain PUBLISH with this topic and payload still has a Remaining Length of only 268,435,453.
  expect(codec.qosZeroBindingFits(7, largest - 12)).toBe(false);
  expect(codec.qosZeroBindingFits(7, largest - 12, largest * 2)).toBe(false);
  expect(codec.qosZeroBindingFits(7, 114, 129)).toBe(true);
  expect(codec.qosZeroBindingFits(7, 114, 128)).toBe(false);
  // The Remaining Length field grows to two bytes.
  expect(codec.qosZeroBindingFits(7, 115, 131)).toBe(true);
  expect(codec.qosZeroBindingFits(7, 115, 130)).toBe(false);
});

test('a direct publish whose binding is too large goes out with its topic before a binding is encoded', async () => {
  const { transport, published } = aliasBroker(60);
  const session = await createTransportClient(transport, { clientId: 'direct-limit', outboundTopicAliasMaximum: 1 }).connect();
  try {
    vi.clearAllMocks();
    await session.publish(topic, 'x'.repeat(21));
    expect(codec.encodeQosZeroAliasPublish).not.toHaveBeenCalled();
    await session.publish(topic, 'x'.repeat(20));
    expect(codec.encodeQosZeroAliasPublish).toHaveBeenCalledTimes(1);
    expect(packetEncoderCalls()).toBe(0);
    expect(published.map((packet) => [packet.topic, packet.properties?.topicAlias, packet.payload.length])).toEqual([
      [topic, undefined, 21],
      [topic, 1, 20],
    ]);
  } finally {
    await session.disconnect();
  }
});
