import { describe, expect, test, vi } from 'vitest';
import { encodePacket } from '../src/codec.js';
import { createTransportClient, type ByteClientOptions, type ReceivedMessage } from '../src/portableClient.js';
import { createReconnectingClient, type ReconnectEvent } from '../src/reconnect.js';
import { createSessionState } from '../src/sessionState.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { exchangeBroker, settle, type ExchangeScript } from './experiments/exchange-broker.js';

const encoder = new TextEncoder();
const decoder = new TextDecoder();

interface Publication {
  readonly qos?: 0 | 1 | 2;
  readonly messageId?: number;
  readonly identifiers?: readonly number[];
}

/** The bytes of a PUBLISH from the broker. Its payload is its topic. */
function publish(topic: string, { qos = 0, messageId = 1, identifiers }: Publication = {}): number[] {
  const fields = {
    cmd: 'publish',
    topic,
    payload: encoder.encode(topic),
    ...(identifiers === undefined ? {} : { subscriptionIdentifiers: identifiers }),
  } as const;
  return [...encodePacket(qos === 0 ? fields : { ...fields, qos, messageId })];
}

/** Record `<name> <topic> <QoS>` for each message. */
function recorder() {
  const calls: string[] = [];
  const record = (name: string) => (message: Readonly<Pick<ReceivedMessage, 'topic' | 'qos'>>) => {
    calls.push(name + ' ' + message.topic + ' ' + String(message.qos));
  };
  return { calls, record };
}

async function connect(options: ReadonlyDeep<Partial<ByteClientOptions>> = {}, script: Readonly<ExchangeScript> = {}) {
  const peer = exchangeBroker(script);
  const { calls, record } = recorder();
  const onSessionEnd = vi.fn<(event: unknown) => void>();
  const session = await createTransportClient(peer.transport, {
    clientId: 'handlers',
    onMessage: record('options'),
    onSessionEnd,
    ...options,
  }).connect();
  return { peer, session, calls, record, onSessionEnd, remote: peer.connection(0) };
}

const unsuback = (messageId: number, granted = 0) => [...encodePacket({ cmd: 'unsuback', messageId, granted: [granted] })];

describe('messages for a subscription handler', () => {
  test('identifiers choose the handlers, and the options get the rest', async () => {
    const { remote, session, calls, record } = await connect();
    await session.subscribe('sensors/+/temp', { onMessage: record('temp') });
    await session.subscribe('sensors/#', { onMessage: record('all') });
    await session.subscribe('alerts/#');
    expect(remote.packets.slice(1)).toMatchObject([
      { cmd: 'subscribe', topics: ['sensors/+/temp'], subscriptionIdentifier: 1 },
      { cmd: 'subscribe', topics: ['sensors/#'], subscriptionIdentifier: 2 },
      { cmd: 'subscribe', topics: ['alerts/#'] },
    ]);
    expect(remote.packets[3]).not.toHaveProperty('subscriptionIdentifier');
    // One copy with both identifiers, as Mosquitto sends it, and one copy for each subscription.
    remote.deliverBytes(publish('sensors/a/temp', { identifiers: [1, 2] }));
    remote.deliverBytes(publish('sensors/b/temp', { identifiers: [2] }));
    remote.deliverBytes(publish('sensors/b/temp', { identifiers: [1] }));
    remote.deliverBytes(publish('alerts/fire'));
    expect(calls).toEqual([
      'temp sensors/a/temp 0',
      'all sensors/a/temp 0',
      'all sensors/b/temp 0',
      'temp sensors/b/temp 0',
      'options alerts/fire 0',
    ]);
  });

  test('without Subscription Identifiers the filters choose the handlers', async () => {
    const { remote, session, calls, record } = await connect({}, { connack: () => ({ subscriptionIdentifiersAvailable: false }) });
    await session.subscribe('sensors/+/temp', { onMessage: record('temp') });
    await session.subscribe('sensors/#', { onMessage: record('all') });
    expect(remote.packets[1]).not.toHaveProperty('subscriptionIdentifier');
    remote.deliverBytes(publish('sensors/a/temp'));
    remote.deliverBytes(publish('sensors/a'));
    remote.deliverBytes(publish('alerts/fire'));
    expect(calls).toEqual(['temp sensors/a/temp 0', 'all sensors/a/temp 0', 'all sensors/a 0', 'options alerts/fire 0']);
  });

  test('a route changes between the packets of one chunk', async () => {
    const { remote, session, calls, record } = await connect({}, { suback: () => 0 });
    const subscribing = session.subscribe('a', { onMessage: record('first') });
    await subscribing;
    const replacing = session.subscribe('a', { onMessage: record('second') });
    await replacing;
    const removing = session.unsubscribe('a');
    await settle();
    remote.deliverBytes([...publish('a', { identifiers: [1] }), ...unsuback(3), ...publish('a', { identifiers: [1] })]);
    await removing;
    expect(calls).toEqual(['second a 0', 'options a 0']);
  });

  test('a refused SUBACK leaves no handler, and a refused UNSUBACK keeps it', async () => {
    const { remote, session, calls, record } = await connect({}, { suback: (topic) => (topic === 'no' ? 0x87 : 0) });
    await expect(session.subscribe('no', { onMessage: record('refused') })).rejects.toMatchObject({ code: 'ERR_MQTT_REFUSED' });
    remote.deliverBytes(publish('no', { identifiers: [1] }));
    await session.subscribe('yes', { onMessage: record('kept') });
    const removing = session.unsubscribe('yes');
    await settle();
    remote.deliverBytes(unsuback(3, 0x87));
    await expect(removing).rejects.toMatchObject({ code: 'ERR_MQTT_REFUSED' });
    remote.deliverBytes(publish('yes', { identifiers: [2] }));
    expect(calls).toEqual(['options no 0', 'kept yes 0']);
  });

  test.each([
    [
      'throws',
      () => {
        throw new Error('handler failed');
      },
    ],
    ['rejects', async () => Promise.reject(new Error('handler failed'))],
  ] as const)('a QoS 0 handler that %s ends the session with its error', async (_name, onMessage) => {
    const { remote, session, onSessionEnd } = await connect();
    await session.subscribe('a', { onMessage });
    remote.deliverBytes(publish('a', { identifiers: [1] }));
    await settle();
    expect(onSessionEnd).toHaveBeenCalledExactlyOnceWith({ kind: 'error', error: new Error('handler failed') });
    await expect(session.ping()).rejects.toThrow('handler failed');
  });

  test('a QoS 0 handler can return a value that is not a promise', async () => {
    const { remote, session, onSessionEnd } = await connect();
    const topics: string[] = [];
    // A function type that returns void accepts this handler, but the lint rules of this repository do not.
    const onMessage: unknown = () => topics.push('a');
    const subscribe: unknown = session.subscribe.bind(session);
    if (typeof subscribe !== 'function') throw new Error('Expected a function');
    await Reflect.apply(subscribe, undefined, ['a', { onMessage }]);
    remote.deliverBytes(publish('a', { identifiers: [1] }));
    remote.deliverBytes(publish('a', { identifiers: [1] }));
    await session.subscribe('b');
    expect(topics).toEqual(['a', 'a']);
    expect(onSessionEnd).not.toHaveBeenCalled();
  });

  test('a value that is not a function rejects before anything is sent', async () => {
    const { remote, session } = await connect();
    const subscribe: unknown = session.subscribe.bind(session);
    if (typeof subscribe !== 'function') throw new Error('Expected a function');
    await expect(Reflect.apply(subscribe, undefined, ['a', { onMessage: 'handler' }])).rejects.toMatchObject({
      code: 'ERR_MQTT_INVALID_ARGUMENT',
      message: 'MQTT onMessage must be a function',
    });
    expect(remote.frames).toEqual([]);
  });
});

describe('acknowledged messages for subscription handlers', () => {
  test.each([
    [1, 'puback 7'],
    [2, 'pubrec 7'],
  ] as const)('a QoS %i message is acknowledged after every handler of it', async (qos, acknowledgment) => {
    const { peer, remote, session } = await connect();
    const slow = Promise.withResolvers<void>();
    const slower = Promise.withResolvers<void>();
    await session.subscribe('a', { qos, onMessage: async () => slow.promise });
    await session.subscribe('#', { qos, onMessage: async () => slower.promise });
    const before = peer.sent(0).length;
    remote.deliverBytes(publish('a', { qos, messageId: 7, identifiers: [1, 2] }));
    slow.resolve();
    await settle();
    expect(peer.sent(0).slice(before)).toEqual([]);
    slower.resolve();
    await settle();
    expect(peer.sent(0).slice(before)).toEqual([acknowledgment]);
  });

  test.each([1, 2] as const)('a QoS %i message whose handler fails is not acknowledged', async (qos) => {
    const { peer, remote, session, onSessionEnd } = await connect();
    const failure = new Error('handler failed');
    await session.subscribe('a', { qos, onMessage: async () => Promise.reject(failure) });
    await session.subscribe('#', { qos, onMessage() {} });
    const before = peer.sent(0).length;
    remote.deliverBytes(publish('a', { qos, messageId: 7, identifiers: [1, 2] }));
    await settle();
    expect(onSessionEnd).toHaveBeenCalledExactlyOnceWith({ kind: 'error', error: failure });
    expect(peer.sent(0).slice(before)).toEqual([]);
  });

  test('a handler can unsubscribe, and it still gets the messages that arrived before the UNSUBACK', async () => {
    const { peer, remote, session, calls, record } = await connect(
      { receiveMaximum: 3 },
      { answer: ({ cmd, messageId }) => (cmd === 'unsubscribe' && messageId !== undefined ? [] : undefined) },
    );
    const finished: string[] = [];
    await session.subscribe('a', {
      qos: 1,
      onMessage: async (message: ReadonlyDeep<ReceivedMessage>) => {
        record('handler')(message);
        if (finished.length > 0) return;
        await session.unsubscribe('a');
        finished.push('unsubscribed');
      },
    });
    remote.deliverBytes([
      ...publish('a', { qos: 1, messageId: 11, identifiers: [1] }),
      ...publish('a', { qos: 1, messageId: 12, identifiers: [1] }),
    ]);
    await settle();
    expect(calls).toEqual(['handler a 1']);
    remote.deliverBytes(unsuback(2));
    await settle();
    expect(finished).toEqual(['unsubscribed']);
    expect(calls).toEqual(['handler a 1', 'handler a 1']);
    expect(peer.sent(0)).toEqual(['subscribe', 'unsubscribe', 'puback 11', 'puback 12']);
    remote.deliverBytes(publish('a', { qos: 1, messageId: 13, identifiers: [1] }));
    await settle();
    expect(calls).toEqual(['handler a 1', 'handler a 1', 'options a 1']);
  });

  test('a message that waits keeps the handler of a SUBSCRIBE without an answer when its UNSUBACK arrives', async () => {
    const { remote, session, calls, record } = await connect({ receiveMaximum: 3 }, { withholdSuback: (topic) => topic === 'a' });
    const slow = Promise.withResolvers<void>();
    await session.subscribe('slow', { qos: 1, onMessage: async () => slow.promise });
    remote.deliverBytes(publish('slow', { qos: 1, messageId: 11, identifiers: [1] }));
    const subscribing = session.subscribe('a', { qos: 1, onMessage: record('handler') });
    const removing = session.unsubscribe('a');
    await settle();
    remote.deliverBytes(publish('a', { qos: 1, messageId: 12, identifiers: [2] }));
    // The UNSUBACK arrives before the SUBACK of the earlier command.
    remote.deliverBytes(unsuback(3));
    await removing;
    slow.resolve();
    await settle();
    expect(calls).toEqual(['handler a 1']);
    remote.deliverBytes([...encodePacket({ cmd: 'suback', messageId: 2, granted: [1] })]);
    await subscribing;
    remote.deliverBytes(publish('a', { qos: 1, messageId: 13, identifiers: [2] }));
    await settle();
    expect(calls).toEqual(['handler a 1', 'options a 1']);
  });

  test('a message that waits never goes to a handler that came later', async () => {
    const { remote, session, calls, record } = await connect({ receiveMaximum: 3 });
    const first = Promise.withResolvers<void>();
    await session.subscribe('a', {
      qos: 1,
      onMessage: async (message: ReadonlyDeep<ReceivedMessage>) => {
        record('first')(message);
        await first.promise;
      },
    });
    remote.deliverBytes([
      ...publish('a', { qos: 1, messageId: 11, identifiers: [1] }),
      ...publish('a', { qos: 1, messageId: 12, identifiers: [1] }),
      ...publish('b', { qos: 1, messageId: 13 }),
    ]);
    await session.subscribe('a', { qos: 1, onMessage: record('second') });
    await session.subscribe('b', { qos: 1, onMessage: record('second') });
    first.resolve();
    await settle();
    expect(calls).toEqual(['first a 1', 'first a 1', 'options b 1']);
  });
});

describe('a client without onMessage', () => {
  const own = { onMessage: undefined };

  test.each([
    [1, 'puback'],
    [2, 'pubrec'],
  ] as const)('a QoS %i subscription needs only its own handler', async (qos, answer) => {
    const events: unknown[] = [];
    const onDiagnostic = (event: Readonly<{ kind: string }>): void => {
      if (event.kind === 'refused' || event.kind === 'dropped') events.push(event);
    };
    const { peer, remote, session, calls, record } = await connect({ ...own, onDiagnostic });
    await expect(session.subscribe('b', { qos })).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT', fatal: false });
    await session.subscribe('a', { qos, onMessage: record('handler') });
    remote.deliverBytes(publish('a', { qos, messageId: 7, identifiers: [1] }));
    await settle();
    expect(calls).toEqual([`handler a ${String(qos)}`]);
    expect(remote.packets.at(-1)).toMatchObject({ cmd: answer, messageId: 7, reasonCode: 0 });
    const removing = session.unsubscribe('a');
    await settle();
    remote.deliverBytes([...unsuback(2), ...publish('a', { qos, messageId: 8, identifiers: [1] })]);
    await removing;
    await settle();
    expect(calls).toHaveLength(1);
    expect(remote.packets.at(-1)).toMatchObject({ cmd: answer, messageId: 8, reasonCode: qos === 1 ? 0x83 : 0 });
    expect(events).toEqual([{ kind: qos === 1 ? 'refused' : 'dropped', qos }]);
    expect(peer.connections).toHaveLength(1);
  });

  test('a resumed session delivers to its handler, also when the SUBACK of it never arrived', async () => {
    const { calls, record } = recorder();
    const peer = exchangeBroker({
      connack: (index) => ({ sessionPresent: index > 1 }),
      withholdSuback: () => true,
      // The message arrives in one chunk with the CONNACK.
      answer: ({ cmd }, connection) =>
        cmd === 'connect' && connection === 2
          ? [{ cmd: 'publish', topic: 'a', payload: '', qos: 1, messageId: 5, subscriptionIdentifiers: [1] }]
          : undefined,
    });
    const options = { clientId: 'handlers', sessionExpiryInterval: 60, sessionState: createSessionState() };
    const first = await createTransportClient(peer.transport, options).connect();
    const subscribing = first.subscribe('a', { qos: 1, onMessage: record('handler') }).catch((reason: unknown) => reason);
    await settle();
    peer.connection(0).end();
    await expect(subscribing).resolves.toBeInstanceOf(Error);
    const second = await createTransportClient(peer.transport, { ...options, cleanStart: false }).connect();
    await settle();
    expect(calls).toEqual(['handler a 1']);
    expect(peer.sent(1)).toEqual(['puback 5']);
    await second.disconnect();
  });
});

describe('a resumed session without onMessage', () => {
  const resumable = { clientId: 'handlers', sessionExpiryInterval: 60, cleanStart: false };

  test('a stored message without an identifier reaches the handler after its filter got one', async () => {
    const { calls, record } = recorder();
    const peer = exchangeBroker({
      connack: (index) => ({ sessionPresent: index > 1, subscriptionIdentifiersAvailable: index > 1 }),
    });
    const options = { ...resumable, sessionState: createSessionState() };
    const first = await createTransportClient(peer.transport, options).connect();
    await first.subscribe('a/#', { qos: 1, onMessage: record('old') });
    await first.disconnect();
    const second = await createTransportClient(peer.transport, options).connect();
    await second.subscribe('a/#', { qos: 1, onMessage: record('new') });
    peer.connection(1).deliverBytes(publish('a/b', { qos: 1, messageId: 7 }));
    await settle();
    expect(calls).toEqual(['new a/b 1']);
    expect(peer.sent(1)).toEqual(['subscribe', 'puback 7']);
    await second.disconnect();
  });

  test('it can resume when only subscriptions with a handler existed, also after the last one ended', async () => {
    const peer = exchangeBroker({ connack: (index) => ({ sessionPresent: index > 1 }) });
    const options = { ...resumable, sessionState: createSessionState() };
    const first = await createTransportClient(peer.transport, options).connect();
    await first.subscribe('a', { qos: 1, onMessage() {} });
    const removing = first.unsubscribe('a');
    await settle();
    peer.connection(0).deliverBytes(unsuback(2));
    await removing;
    peer.connection(0).end();
    await settle();
    const second = await createTransportClient(peer.transport, options).connect();
    expect(second.connection.sessionPresent).toBe(true);
    await second.disconnect();
  });

  test('a handler of another subscription does not allow a resume without onMessage', async () => {
    const peer = exchangeBroker({ connack: (index) => ({ sessionPresent: index > 1 }) });
    const options = { ...resumable, sessionState: createSessionState() };
    const first = await createTransportClient(peer.transport, { ...options, onMessage() {} }).connect();
    await first.subscribe('a', { qos: 1 });
    await first.subscribe('z', { qos: 2, onMessage() {} });
    await first.disconnect();
    await expect(createTransportClient(peer.transport, options).connect()).rejects.toMatchObject({
      code: 'ERR_MQTT_INVALID_ARGUMENT',
      message:
        'MQTT session can hold a QoS 1 subscription, which needs a handler. Set onMessage, or name the subscriptions in the handlers of openSessionFile()',
    });
    expect(peer.connections).toHaveLength(1);
  });
});

describe('the size of a SUBSCRIBE with an identifier', () => {
  // 1 header byte, 1 length byte, 2 identifier bytes, 1 property length byte, 2 property bytes, 3 filter bytes, 1 option
  // byte.
  test.each([
    ['maximumPacketSize', { connack: () => ({ maximumPacketSize: 11 }) }, {}],
    ['maxPendingSubscriptionBytes', {}, { maxPendingSubscriptionBytes: 11 }],
  ] as const)('counts toward %s', async (_name, script, limits) => {
    const { remote, session } = await connect(limits, script);
    await expect(session.subscribe('ab', { onMessage() {} })).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
    await session.subscribe('ab');
    await session.subscribe('a', { onMessage() {} });
    expect(remote.frames.map(({ length }: readonly number[]) => length)).toEqual([10, 11]);
  });

  test('a SUBSCRIBE that found no room leaves the handler of the one before it', async () => {
    const { remote, session, calls, record } = await connect(
      { maxPendingSubscriptions: 1 },
      { connack: () => ({ subscriptionIdentifiersAvailable: false }), withholdSuback: () => true },
    );
    const first = session.subscribe('a', { onMessage: record('first') });
    await expect(session.subscribe('a', { onMessage: record('second') })).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
    remote.deliverBytes(publish('a'));
    remote.deliverBytes([...encodePacket({ cmd: 'suback', messageId: 1, granted: [0] })]);
    await first;
    remote.deliverBytes(publish('a'));
    expect(calls).toEqual(['first a 0', 'first a 0']);
  });

  test('a SUBSCRIBE that found no room leaves no handler', async () => {
    const { remote, session, calls } = await connect({ maxPendingSubscriptionBytes: 11 });
    await expect(session.subscribe('ab', { onMessage() {} })).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
    remote.deliverBytes(publish('ab'));
    expect(calls).toEqual(['options ab 0']);
  });
});

describe('subscription handlers of a session that outlives its connection', () => {
  const queued = (messageId: number) => ({ qos: 1, messageId, identifiers: [1] }) as const;

  test('a resumed session delivers to the handlers of the last connection', async () => {
    const sessionState = createSessionState();
    const { calls, record } = recorder();
    const peer = exchangeBroker({ connack: (index) => ({ sessionPresent: index === 2 }) });
    const open = async (cleanStart: boolean) =>
      createTransportClient(peer.transport, {
        clientId: 'handlers',
        cleanStart,
        sessionExpiryInterval: 60,
        sessionState,
        onMessage: record('options'),
      }).connect();
    const first = await open(true);
    await first.subscribe('a', { qos: 1, onMessage: record('handler') });
    await first.disconnect();
    const second = await open(false);
    peer.connection(1).deliverBytes(publish('a', queued(5)));
    await settle();
    expect(calls).toEqual(['handler a 1']);
    await second.disconnect();
    // The broker lost the session, so its subscriptions and their handlers are gone.
    await open(false);
    peer.connection(2).deliverBytes(publish('a', queued(6)));
    await settle();
    expect(calls).toEqual(['handler a 1', 'options a 1']);
  });

  function reconnecting(resume: boolean) {
    vi.useFakeTimers();
    const { calls, record } = recorder();
    const events: ReconnectEvent[] = [];
    const peer = exchangeBroker({ connack: (index) => ({ sessionPresent: resume && index > 1 }) });
    const client = createReconnectingClient(
      (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
      { clientId: 'handlers', sessionExpiryInterval: 60, onMessage: record('options') },
      {
        resume,
        subscriptions: [{ topic: 'a', qos: 1, onMessage: record('handler') }],
        onReconnect: (event) => void events.push(event),
      },
    );
    return { peer, calls, events, client };
  }

  test.each([true, false])('the reconnecting client keeps its handlers with resume %s', async (resume) => {
    const { peer, calls, client } = reconnecting(resume);
    try {
      await client.session();
      peer.connection(0).deliverBytes(publish('a', queued(5)));
      await settle();
      peer.connection(0).end();
      await settle();
      client.retryNow();
      await client.session();
      peer.connection(1).deliverBytes(publish('a', queued(6)));
      await settle();
      expect(calls).toEqual(['handler a 1', 'handler a 1']);
      expect(peer.sent(1)).toEqual(resume ? ['puback 6'] : ['subscribe', 'puback 6']);
      await client.disconnect();
    } finally {
      vi.useRealTimers();
    }
  });

  test('the reconnecting client reads each subscription once', async () => {
    const { calls, record } = recorder();
    const reads: string[] = [];
    const once = <Value>(name: string, value: Value): Value => {
      if (reads.includes(name)) throw new Error('Read ' + name + ' twice');
      reads.push(name);
      return value;
    };
    const peer = exchangeBroker();
    const client = createReconnectingClient(
      (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
      { clientId: 'handlers' },
      {
        subscriptions: [
          {
            get topic() {
              return once('topic', 'a');
            },
            get qos() {
              return once('qos', 0 as const);
            },
            get onMessage() {
              return once('onMessage', record('handler'));
            },
          },
        ],
      },
    );
    await client.session();
    peer.connection(0).deliverBytes(publish('a', { identifiers: [1] }));
    expect(calls).toEqual(['handler a 0']);
    expect(reads.toSorted()).toEqual(['onMessage', 'qos', 'topic']);
    await client.disconnect();
  });

  test('the reconnecting client rejects a handler that is not a function', () => {
    const subscriptions: unknown = [{ topic: 'a', onMessage: 'handler' }];
    const create = (): never => {
      throw new Error('No attempt expected');
    };
    expect(() => {
      Reflect.apply(createReconnectingClient, undefined, [create, {}, { subscriptions }]);
    }).toThrow('Invalid MQTT subscription handler');
  });
});

test('a session without subscription handlers delivers its messages unchanged', async () => {
  const onMessage = vi.fn<(message: ReadonlyDeep<ReceivedMessage>) => void>();
  const { remote, session } = await connect({ onMessage });
  await session.subscribe('a');
  remote.deliverBytes(publish('a', { identifiers: [5] }));
  expect(onMessage).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({ topic: 'a', subscriptionIdentifiers: [5] }));
  expect(decoder.decode(onMessage.mock.calls[0]?.[0].payload)).toBe('a');
});
