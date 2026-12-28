import { generate } from 'mqtt-packet';
import { describe, expect, test } from 'vitest';
import { encodePacket, PacketDecoder, type BrokerPacket } from '../src/codec.js';
import { MqttError } from '../src/mqttError.js';
import { createTransportClient, type ByteClientOptions, type ByteInbound, type ReadonlyBytes } from '../src/portableClient.js';
import { createReconnectingClient, type ReconnectEvent } from '../src/reconnect.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { exchangeBroker, type ExchangeScript } from './experiments/exchange-broker.js';

const flags = [false, true].flatMap((noLocal) =>
  [false, true].flatMap((retainAsPublished) =>
    ([0, 1, 2] as const).flatMap((retainHandling) =>
      ([0, 1, 2] as const).map((qos) => ({ qos, noLocal, retainAsPublished, retainHandling })),
    ),
  ),
);

async function connect(script: Readonly<ExchangeScript> = {}) {
  const peer = exchangeBroker(script);
  const session = await createTransportClient(peer.transport, {
    clientId: 'options',
    onQosOneMessage: () => {},
    onQosTwoMessage: () => {},
  }).connect();
  return { session, remote: peer.connection(0) };
}

/**
 * A session on a transport that reads the options byte of each SUBSCRIBE and grants QoS 0. The decoder of the other
 * scripted broker does not read shared filters.
 */
async function connectShared(connack: Readonly<{ wildcardSubscriptionAvailable?: boolean }> = {}) {
  const options: (number | undefined)[] = [];
  const session = await createTransportClient(
    {
      name: 'Options broker',
      async open(inbound: Readonly<ByteInbound>) {
        return Promise.resolve({
          bufferedBytes: 0,
          async write(bytes: ReadonlyBytes) {
            const answer = (packet: ReadonlyDeep<BrokerPacket>): void => {
              inbound.bytes(encodePacket(packet));
            };
            if (bytes[0] === 0x10) answer({ cmd: 'connack', sessionPresent: false, reasonCode: 0, ...connack });
            if (bytes[0] === 0x82) {
              options.push(bytes[bytes.length - 1]);
              answer({ cmd: 'suback', messageId: ((bytes[2] ?? 0) << 8) | (bytes[3] ?? 0), granted: [0] });
            }
            return Promise.resolve();
          },
          async close() {
            return Promise.resolve();
          },
        });
      },
    },
    { clientId: 'options' },
  ).connect();
  return { session, options };
}

describe('the codec', () => {
  test('writes every combination as mqtt-packet does and reads it back', () => {
    for (const { qos, noLocal, retainAsPublished, retainHandling } of flags) {
      const options = { qos, noLocal, retainAsPublished, retainHandling };
      const bytes = encodePacket({ cmd: 'subscribe', messageId: 1, topics: ['a', 'b/#'], ...options });
      const subscriptions = ['a', 'b/#'].map((topic) => ({ topic, qos, nl: noLocal, rap: retainAsPublished, rh: retainHandling }));
      expect(Buffer.from(bytes)).toEqual(generate({ cmd: 'subscribe', messageId: 1, subscriptions }, { protocolVersion: 5 }));
      expect(new PacketDecoder().push(bytes)).toEqual([
        {
          cmd: 'subscribe',
          messageId: 1,
          topics: ['a', 'b/#'],
          ...(qos === 0 ? {} : { qos }),
          ...(noLocal ? { noLocal } : {}),
          ...(retainAsPublished ? { retainAsPublished } : {}),
          ...(retainHandling === 0 ? {} : { retainHandling }),
        },
      ]);
    }
  });

  test('MQTT-3.8.3-5: rejects reserved bits and values', () => {
    const subscribe = (options: number) => Uint8Array.of(0x82, 7, 0, 1, 0, 0, 1, 97, options);
    expect(new PacketDecoder().push(subscribe(0x2e))).toHaveLength(1);
    for (const options of [0x03, 0x30, 0x40, 0x80])
      expect(() => new PacketDecoder().push(subscribe(options))).toThrow('Unsupported subscription options');
  });

  test('rejects a SUBSCRIBE whose filters have different options', () => {
    const subscribe = (first: number, second: number) => Uint8Array.of(0x82, 11, 0, 1, 0, 0, 1, 97, first, 0, 1, 98, second);
    expect(new PacketDecoder().push(subscribe(0x14, 0x14))).toMatchObject([
      { topics: ['a', 'b'], noLocal: true, retainHandling: 1 },
    ]);
    for (const second of [0x15, 0x10, 0x1c, 0x24])
      expect(() => new PacketDecoder().push(subscribe(0x14, second))).toThrow('Unsupported subscription options');
  });

  test('MQTT-3.8.3-4: does not encode noLocal for a shared subscription', () => {
    const packet = { cmd: 'subscribe', messageId: 1, topics: ['a', '$share/g/a'] } as const;
    expect(() => encodePacket({ ...packet, noLocal: true }, { sharedSubscriptions: true })).toThrow(
      'A shared MQTT subscription cannot set noLocal',
    );
    expect(encodePacket({ ...packet, noLocal: false, retainHandling: 1 }, { sharedSubscriptions: true }).at(-1)).toBe(0x10);
  });

  test('checks the values that it writes when a getter changes them', () => {
    let reads = 0;
    const changing = {
      cmd: 'subscribe',
      messageId: 1,
      topics: ['$share/g/a'],
      get noLocal() {
        reads += 1;
        return reads === 1;
      },
    } as const;
    expect(() => encodePacket(changing, { sharedSubscriptions: true })).toThrow('A shared MQTT subscription cannot set noLocal');
    expect(reads).toBe(1);
    const filters = [['a'], ['$share/g/a']] as const;
    let turn = 0;
    const moving = {
      cmd: 'subscribe',
      messageId: 1,
      noLocal: true,
      get topics() {
        const topics = filters[turn] ?? filters[1];
        turn += 1;
        return topics;
      },
    } as const;
    expect([...encodePacket(moving, { sharedSubscriptions: true })]).toEqual([0x82, 7, 0, 1, 0, 0, 1, 97, 4]);
  });

  test('rejects a retainHandling that a getter changes after an invalid value', () => {
    let reads = 0;
    const packet: unknown = {
      cmd: 'subscribe',
      messageId: 1,
      topics: ['a'],
      get retainHandling() {
        reads += 1;
        return reads === 1 ? 3 : 0;
      },
    };
    expect(() => {
      Reflect.apply(encodePacket, undefined, [packet]);
    }).toThrow('MQTT subscription retainHandling must be 0, 1 or 2');
  });
});

describe('subscribe()', () => {
  test('sends the options, and leaves an option with its default out', async () => {
    const { session, remote } = await connect();
    await session.subscribe('a');
    await session.subscribe('b', { qos: 1, noLocal: true, retainAsPublished: true, retainHandling: 2 });
    expect(remote.packets.slice(1)).toEqual([
      { cmd: 'subscribe', messageId: 1, topics: ['a'] },
      { cmd: 'subscribe', messageId: 2, topics: ['b'], qos: 1, noLocal: true, retainAsPublished: true, retainHandling: 2 },
    ]);
  });

  test('takes null options as none, and rejects a QoS of null', async () => {
    const { session, remote } = await connect();
    // The test passes values the types exclude, as a JavaScript caller could.
    const bound = session.subscribe.bind(session);
    const subscribe = async (options: unknown): Promise<void> => {
      await Reflect.apply(bound, undefined, ['a', options]);
    };
    await subscribe(null);
    expect(remote.packets.slice(1)).toEqual([{ cmd: 'subscribe', messageId: 1, topics: ['a'] }]);
    await expect(subscribe({ qos: null })).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT', fatal: false });
    expect(remote.packets).toHaveLength(2);
  });

  test('sends the options of a shared subscription', async () => {
    const { session, options } = await connectShared();
    await session.subscribe('$share/g/c', { noLocal: false, retainHandling: 1 });
    await session.subscribe('$share/g/c', { retainAsPublished: true });
    expect(options).toEqual([0x10, 0x08]);
  });

  test.each([
    ['noLocal that is not a boolean', 'a', { noLocal: 1 }],
    ['retainAsPublished that is not a boolean', 'a', { retainAsPublished: 'yes' }],
    ['retainHandling 3', 'a', { retainHandling: 3 }],
    ['noLocal on a shared subscription', '$share/g/a', { noLocal: true }],
  ])('rejects %s and writes nothing', async (_name, filter, options: Readonly<Record<string, unknown>>) => {
    const { session, remote } = await connect();
    // The test passes a value the types exclude, as a JavaScript caller could.
    const subscribe: unknown = session.subscribe.bind(session);
    if (typeof subscribe !== 'function') throw new Error('Expected a function');
    await expect(Reflect.apply(subscribe, undefined, [filter, options])).rejects.toMatchObject({
      code: 'ERR_MQTT_INVALID_ARGUMENT',
      fatal: false,
    });
    expect(remote.packets).toHaveLength(1);
    await session.subscribe('still open');
  });

  test('rejects a filter that the broker said it does not support, and still allows unsubscribe()', async () => {
    const { session, remote } = await connect({
      connack: () => ({ wildcardSubscriptionAvailable: false, sharedSubscriptionAvailable: false }),
      answer: () => [],
    });
    for (const [filter, message] of [
      ['a/+', 'Broker does not support wildcard subscriptions'],
      ['#', 'Broker does not support wildcard subscriptions'],
      ['$share/g/a', 'Broker does not support shared subscriptions'],
    ] as const)
      await expect(session.subscribe(filter)).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT', message, fatal: false });
    expect(remote.packets).toHaveLength(1);
    await session.subscribe('a');
    const removing = session.unsubscribe('a/+');
    remote.deliverBytes([...encodePacket({ cmd: 'unsuback', messageId: 2, granted: [17] })]);
    await expect(removing).resolves.toEqual({ reasonCode: 17 });
  });

  test('a shared filter with a wildcard needs both features', async () => {
    const { session } = await connectShared({ wildcardSubscriptionAvailable: false });
    await expect(session.subscribe('$share/g/a')).resolves.toMatchObject({ grantedQos: 0 });
    await expect(session.subscribe('$share/g/+')).rejects.toThrow('Broker does not support wildcard subscriptions');
  });
});

describe('createReconnectingClient', () => {
  test('sends the options of each subscription', async () => {
    const peer = exchangeBroker({ connack: () => ({ sharedSubscriptionAvailable: false }) });
    const events: Readonly<ReconnectEvent>[] = [];
    const client = createReconnectingClient(
      (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
      { clientId: 'options' },
      {
        subscriptions: [{ topic: 'a', noLocal: true, retainHandling: 1 }, { topic: '$share/g/a' }],
        onReconnect: (event) => {
          events.push(event);
        },
      },
    );
    await client.session();
    expect(peer.connection(0).packets.slice(1)).toEqual([
      { cmd: 'subscribe', messageId: 1, topics: ['a'], noLocal: true, retainHandling: 1 },
    ]);
    expect(events).toMatchObject([
      {
        kind: 'connected',
        subscriptions: [
          { topic: 'a', result: { reasonCode: 0 } },
          { topic: '$share/g/a', error: { code: 'ERR_MQTT_INVALID_ARGUMENT' } },
        ],
      },
    ]);
    await client.disconnect();
  });

  test.each([
    [{ topic: 'a', retainHandling: 3 }, 'MQTT subscription retainHandling must be 0, 1 or 2'],
    [{ topic: '$share/g/a', noLocal: true }, 'A shared MQTT subscription cannot set noLocal'],
  ])('rejects %o before any attempt', (subscription: Readonly<Record<string, unknown>>, message) => {
    const peer = exchangeBroker({});
    expect(() => {
      Reflect.apply(createReconnectingClient, undefined, [
        (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
        { clientId: 'options' },
        { subscriptions: [subscription] },
      ]);
    }).toThrow(new MqttError('ERR_MQTT_INVALID_ARGUMENT', message));
  });
});
