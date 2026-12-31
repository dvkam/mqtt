import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { parallel } from '../src/delivery.js';
import { encodePacket } from '../src/codec.js';
import { MqttError } from '../src/mqttError.js';
import { connectPortable, type PacketTransport, type ReceivedPacket } from '../src/portable.js';
import { createTransportClient, type ByteClientOptions, type SessionEnd } from '../src/portableClient.js';
import { portablePlatform } from '../src/portablePlatform.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { durableSession, type DurableSession } from './experiments/durable-session.js';
import {
  acknowledge,
  exchangeBroker,
  settle,
  type Delivery,
  type ExchangeScript,
  type ReadPacket,
} from './experiments/exchange-broker.js';

// These tests drive the public client over a scripted broker, with a session state whose commits the test resolves by
// hand. `flush` makes every change so far durable. Each test stops between a change and its commit and checks what is on
// the wire at that point and what a restarted process would find, through `reopen`.

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'performance'] });
});

afterEach(() => {
  vi.useRealTimers();
});

interface Tracked<Value> {
  readonly promise: Readonly<Promise<Value>>;
  settled: boolean;
}

function track<Value>(promise: Readonly<Promise<Value>>): Tracked<Value> {
  const tracked: Tracked<Value> = { promise, settled: false };
  const settled = (): void => {
    tracked.settled = true;
  };
  promise.then(settled, settled);
  return tracked;
}

type Options = ReadonlyDeep<Partial<ByteClientOptions>>;

function connect(store: DurableSession, script: Readonly<ExchangeScript>, options: Options = {}) {
  const peer = exchangeBroker(script);
  const ends: SessionEnd[] = [];
  const connecting = track(
    createTransportClient(peer.transport, {
      clientId: 'client',
      sessionExpiryInterval: 60,
      sessionState: store.binding.state,
      onSessionEnd(event) {
        ends.push(event);
      },
      ...options,
    }).connect(),
  );
  return { peer, ends, connecting };
}

/** Connect a client to a new broker session and make the start of that session durable. */
async function open(script: Readonly<ExchangeScript> = {}, options: Options = {}) {
  const store = durableSession({ mode: 'hand' });
  const { peer, ends, connecting } = connect(store, script, options);
  await settle();
  store.flush();
  const session = await connecting.promise;
  return { store, peer, ends, session, sent: () => peer.sent(0) };
}

/** What a process that starts now finds in its store. */
function restarted(store: DurableSession) {
  const reopened = store.reopen();
  const lease = reopened.binding.claim('client');
  if (lease instanceof MqttError) throw lease;
  return { inFlight: reopened.binding.state.inFlight, phase: lease.inbound.phase };
}

function inbound(messageId: number, dup = false): Delivery {
  return { cmd: 'publish', topic: 'in', payload: 'x', qos: 2, messageId, dup };
}

const stored = (topic: string, messageId: number, qos: 1 | 2) => ({ topic, messageId, qos, acknowledged: false });

/** Run microtasks until the client has called `commit` `count` times in all. */
async function untilCommits(store: DurableSession, count: number): Promise<void> {
  for (let turn = 0; turn < 100 && store.commits() < count; turn++) await Promise.resolve();
  expect(store.commits()).toBe(count);
}

test('a new session is durable before connect() resolves and before the client answers a packet', async () => {
  const store = durableSession({ mode: 'hand' });
  const received: string[] = [];
  const { peer, connecting } = connect(
    store,
    {
      answer: ({ cmd }) =>
        cmd === 'connect' ? [{ cmd: 'publish', topic: 'early', payload: 'x', qos: 1, messageId: 5 }] : undefined,
    },
    {
      onMessage({ topic }: Readonly<{ topic: string }>) {
        received.push(topic);
      },
    },
  );
  await settle();
  expect(store.changes()).toEqual(['session started']);
  expect(store.durable()).toEqual([]);
  expect(connecting.settled).toBe(false);
  expect(received).toEqual([]);
  expect(peer.sent(0)).toEqual([]);
  // A process that stops here still holds no session, so it does not continue one that the broker replaced.
  expect(store.reopen().binding.claim('other')).not.toBeInstanceOf(MqttError);
  store.flush();
  const session = await connecting.promise;
  await settle();
  expect(received).toEqual(['early']);
  expect(peer.sent(0)).toEqual(['puback 5']);
  expect(store.reopen().binding.claim('other')).toBeInstanceOf(MqttError);
  const closing = session.disconnect();
  await settle();
  store.flush();
  await closing;
});

test('a new session commits before answering a coalesced PUBREL', async () => {
  const store = durableSession({ mode: 'hand' });
  const { peer, connecting } = connect(
    store,
    {
      answer: ({ cmd }) => (cmd === 'connect' ? [{ cmd: 'pubrel', messageId: 7, reasonCode: 0 }] : undefined),
    },
    { cleanStart: false, onMessage() {} },
  );
  await settle();
  expect(store.changes()).toEqual(['session started']);
  expect(store.durable()).toEqual([]);
  expect(peer.sent(0)).toEqual([]);
  expect(connecting.settled).toBe(false);
  store.flush();
  await connecting.promise;
  await settle();
  expect(peer.sent(0)).toEqual(['pubcomp 7']);
});

test('a committing store neither delivers nor acknowledges coalesced packets from a refused session', async () => {
  const store = durableSession({ mode: 'hand' });
  const receive = vi.fn<() => void>();
  const { peer, connecting } = connect(
    store,
    {
      connack: () => ({ sessionPresent: true }),
      answer: ({ cmd }) =>
        cmd === 'connect'
          ? [{ cmd: 'publish', topic: 'early', payload: 'x' }, inbound(8), { cmd: 'pubrel', messageId: 7, reasonCode: 0 }]
          : undefined,
    },
    { cleanStart: false, onMessage: receive },
  );
  await expect(connecting.promise).rejects.toMatchObject({ code: 'ERR_MQTT_SESSION_MISSING', reasonCode: 0 });
  expect(store.changes()).toEqual([]);
  expect(receive).not.toHaveBeenCalled();
  expect(peer.connection(0).frames).toEqual([[0xe0, 0]]);
});

test.each([1, 2] as const)('a QoS %i subscription holds its place until the requested QoS is durable', async (qos) => {
  const { store, session, sent } = await open({}, { onMessage() {}, maxPendingSubscriptions: 1, maxPendingSubscriptionBytes: 9 });
  const first = track(session.subscribe('a', { qos }));
  await settle();
  expect(sent()).toEqual([]);
  expect(store.reopen().binding.deliveryQos()).toBe(0);
  await expect(session.subscribe('b')).rejects.toThrow('MQTT subscription capacity exceeded');
  store.flush();
  expect(store.reopen().binding.deliveryQos()).toBe(qos);
  await expect(first.promise).resolves.toMatchObject({ grantedQos: qos });
  const commits = store.commits();
  await session.subscribe('b');
  expect(store.commits()).toBe(commits);
  expect(sent()).toEqual(['subscribe', 'subscribe']);
});

test('a later UNSUBSCRIBE, SUBSCRIBE or PUBLISH cannot pass a SUBSCRIBE waiting for its commit', async () => {
  const { store, session, peer, sent } = await open({ answer: acknowledge }, { onMessage() {} });
  const first = session.subscribe('a', { qos: 1 });
  const removed = session.unsubscribe('a');
  const next = session.subscribe('b');
  const published = session.publish('b', 'x');
  await settle();
  expect(sent()).toEqual([]);
  // The next commit makes both requests durable and returns undefined in the same turn.
  store.flushInNextCommit();
  const last = session.subscribe('c', { qos: 2 });
  await settle();
  expect(sent()).toEqual(['subscribe', 'unsubscribe', 'subscribe', 'publish b qos 0 id undefined', 'subscribe']);
  peer.connection(0).deliverBytes([...encodePacket({ cmd: 'unsuback', messageId: 2, granted: [0] })]);
  await Promise.all([first, removed, next, published, last]);
});

test.each([1, 2] as const)('a QoS %i PUBLISH cannot pass a SUBSCRIBE when its commit finishes both', async (qos) => {
  const { store, session, sent } = await open({ answer: acknowledge }, { onMessage() {} });
  const subscribed = session.subscribe('a', { qos });
  store.flushInNextCommit();
  const published = session.publish('a', 'x', { qos });
  await settle();
  expect(sent().slice(0, 2)).toEqual(['subscribe', `publish a qos ${String(qos)} id 2`]);
  store.flush();
  await Promise.all([subscribed, published]);
});

test('a packet stays behind a SUBSCRIBE that waits for a later commit than the SUBSCRIBE before it', async () => {
  const { store, session, sent } = await open({ answer: acknowledge }, { onMessage() {} });
  const first = session.subscribe('a', { qos: 1 });
  await settle();
  store.flush();
  // The first wait ends after this call, while the second one still needs a commit of its own.
  const second = session.subscribe('b', { qos: 2 });
  await settle();
  expect(sent()).toEqual(['subscribe']);
  const published = session.publish('b', 'x');
  await settle();
  expect(sent()).toEqual(['subscribe']);
  store.flush();
  await Promise.all([first, second, published]);
  expect(sent()).toEqual(['subscribe', 'subscribe', 'publish b qos 0 id undefined']);
});

test('a QoS 0 PUBLISH does not wait for the commit of a PUBREC', async () => {
  const { store, session, peer, sent } = await open({}, { onMessage() {} });
  peer.connection(0).deliver({ cmd: 'publish', topic: 'in', payload: 'm', qos: 2, messageId: 9 });
  await settle();
  expect(sent()).toEqual([]);
  await session.publish('a', 'x');
  expect(sent()).toEqual(['publish a qos 0 id undefined']);
  store.flush();
  await settle();
  expect(sent()).toEqual(['publish a qos 0 id undefined', 'pubrec 9']);
});

test.each(['timeout', 'end', 'failure'] as const)('%s while committing the request prevents SUBSCRIBE', async (cause) => {
  const { store, peer, session, sent, ends } = await open({}, { onMessage() {}, timeoutMs: 50 });
  const pending = track(session.subscribe('a', { qos: 2 }));
  const later = track(session.unsubscribe('a'));
  await settle();
  expect(sent()).toEqual([]);
  const failure = new Error('The disk is gone');
  if (cause === 'timeout') await vi.advanceTimersByTimeAsync(50);
  else if (cause === 'end') peer.connection(0).end();
  else store.fail(failure);
  const expected = { timeout: { code: 'ERR_MQTT_TIMEOUT' }, end: { code: 'ERR_MQTT_TRANSPORT' }, failure };
  await expect(pending.promise).rejects.toMatchObject(expected[cause]);
  await expect(later.promise).rejects.toMatchObject(expected[cause]);
  store.flush();
  await settle();
  expect(ends).toMatchObject([{ kind: 'error', error: expected[cause] }]);
  expect(sent().filter((cmd) => cmd !== 'disconnect')).toEqual([]);
});

test('a packet transport that does not report its writes gives a waiting SUBSCRIBE no message', async () => {
  const store = durableSession({ mode: 'hand' });
  const lease = store.binding.claim('client');
  if (lease instanceof MqttError) throw lease;
  let receive: (packet: ReceivedPacket) => void = () => {};
  let close: Parameters<PacketTransport['listen']>[1] = () => {};
  const transport: PacketTransport = {
    async send(packet) {
      await Promise.resolve();
      if (packet.cmd === 'connect')
        receive({ cmd: 'connack', sessionPresent: false, reasonCode: 0, subscriptionIdentifiersAvailable: false });
      if (packet.cmd === 'subscribe') receive({ cmd: 'suback', messageId: packet.messageId, granted: [packet.qos ?? 0] });
    },
    listen(onPacket, onClose) {
      receive = onPacket;
      close = onClose;
      return () => {};
    },
    close: async () => Promise.resolve(),
  };
  const calls: string[] = [];
  const named = (name: string) => () => {
    calls.push(name);
  };
  const connecting = connectPortable(transport, { clientId: 'client', session: lease, toBytes: portablePlatform.bytes });
  await settle();
  store.flush();
  const session = await connecting;
  await session.subscribe('a/#', { onMessage: named('wide') });
  const waiting = track(session.subscribe('a/b', { qos: 2, onMessage: named('never written') }));
  await settle();
  receive({ cmd: 'publish', topic: 'a/b', qos: 0, payload: new Uint8Array(), retain: false, dup: false });
  close(new Error('interrupted'));
  await expect(waiting.promise).rejects.toThrow('interrupted');
  expect(calls).toEqual(['wide']);
  expect(store.binding.deliveryQos()).toBe(0);
});

test('MQTT-3.14.4-1: no subscription or waiting publish follows DISCONNECT during a commit', async () => {
  const { store, peer, session, sent } = await open({ hold: ({ cmd }) => cmd === 'disconnect' }, { onMessage() {} });
  const subscribed = track(session.subscribe('a', { qos: 1 }));
  const published = track(session.publish('a', 'x'));
  const closing = track(session.disconnect({ drain: false }));
  await settle();
  store.flush();
  await settle();
  expect(sent()).toEqual(['disconnect']);
  peer.releaseWrites();
  await settle();
  store.flush();
  await closing.promise;
  await expect(subscribed.promise).rejects.toMatchObject({ code: 'ERR_MQTT_CLOSING' });
  await expect(published.promise).rejects.toMatchObject({ code: 'ERR_MQTT_CLOSING' });
  expect(sent()).toEqual(['disconnect']);
});

test.each([1, 2] as const)('the record of a QoS %i publication is durable before its first PUBLISH', async (qos) => {
  const { store, session, sent } = await open({ answer: acknowledge });
  const first = track(session.publish('a', 'x', { qos }));
  const second = track(session.publish('b', 'x', { qos }));
  await settle();
  expect(store.changes()).toEqual(['session started', 'record 1', 'record 2']);
  expect(store.durable()).toEqual(['session started']);
  // A publication is in the store, or it never reached the wire.
  expect(sent()).toEqual([]);
  expect(restarted(store).inFlight).toEqual([]);
  expect(first.settled || second.settled).toBe(false);
  store.flush();
  await settle();
  // The PUBLISH packets leave in the order of the calls, which is also the order a resumed session sends them again in
  // (MQTT-4.6.0-1).
  expect(sent().slice(0, 2)).toEqual([`publish a qos ${String(qos)} id 1`, `publish b qos ${String(qos)} id 2`]);
  expect(restarted(store).inFlight).toEqual([stored('a', 1, qos), stored('b', 2, qos)]);
  store.flush();
  await Promise.all([first.promise, second.promise]);
});

test.each([1, 2] as const)(
  'MQTT-4.6.0-1: a QoS %i PUBLISH waits for the PUBLISH before it, also when the store made both records durable at once',
  async (qos) => {
    const { store, session, sent } = await open({ answer: acknowledge });
    const first = session.publish('a', 'x', { qos });
    // The store fulfills the wait of the first record inside the commit of the second, which then returns undefined.
    store.flushInNextCommit();
    const second = session.publish('b', 'x', { qos });
    await settle();
    store.flush();
    await settle();
    expect(sent().slice(0, 2)).toEqual([`publish a qos ${String(qos)} id 1`, `publish b qos ${String(qos)} id 2`]);
    store.flush();
    await Promise.all([first, second]);
  },
);

test('a PUBLISH that waits behind another joins the batch of its record', async () => {
  const store = durableSession({ mode: 'grouped' });
  const { connecting } = connect(store, { answer: acknowledge, immediate: true });
  const session = await connecting.promise;
  const before = store.batches();
  const first = session.publish('a', 'x', { qos: 1 });
  const second = session.publish('b', 'x', { qos: 1 });
  await Promise.all([first, second]);
  expect(store.batches()).toBe(before + 1);
});

test('a wait in a chain commits nothing after the session ended', async () => {
  const { store, peer, session } = await open({});
  const first = track(session.publish('a', 'x', { qos: 1 }));
  const second = track(session.publish('b', 'x', { qos: 1 }));
  await settle();
  const commits = store.commits();
  peer.connection(0).end();
  await expect(first.promise).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  await expect(second.promise).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  store.flush();
  for (let turn = 0; turn < 3; turn++)
    await new Promise<void>((resolve) => {
      setImmediate(resolve);
    });
  expect(store.commits()).toBe(commits);
});

test('a written publication that the session end rejects commits nothing after the end', async () => {
  const { store, peer, session, sent } = await open({});
  const written = track(session.publish('a', 'x', { qos: 1 }));
  await settle();
  store.flush();
  await settle();
  expect(sent()).toEqual(['publish a qos 1 id 1']);
  const commits = store.commits();
  peer.connection(0).end();
  await expect(written.promise).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  await settle();
  expect(store.commits()).toBe(commits);
});

test('MQTT-4.6.0-1: a PUBLISH waits for an earlier wait that is still open when the one before both ended', async () => {
  const { store, session, sent } = await open({ answer: acknowledge });
  const first = session.publish('a', 'x', { qos: 1 });
  // The first wait is fulfilled, and the second record goes to the next batch before the first wait ends.
  store.flush();
  const second = session.publish('b', 'x', { qos: 1 });
  await settle();
  expect(sent()).toEqual(['publish a qos 1 id 1']);
  // The store fulfills the second wait inside the commit of the third, which then returns undefined.
  store.flushInNextCommit();
  const third = session.publish('c', 'x', { qos: 1 });
  await Promise.all([first, second, third]);
  expect(sent()).toEqual(['publish a qos 1 id 1', 'publish b qos 1 id 2', 'publish c qos 1 id 3']);
});

test('MQTT-4.6.0-4: a PUBREL waits for an earlier wait that is still open when the one before both ended', async () => {
  const { store, peer, session, sent } = await open({
    answer: (packet) => (packet.cmd === 'pubrel' ? acknowledge(packet) : undefined),
  });
  const publishing = ['a', 'b', 'c'].map(async (topic) => session.publish(topic, 'x', { qos: 2 }));
  await settle();
  store.flush();
  await settle();
  const before = store.commits();
  peer.connection(0).deliver({ cmd: 'pubrec', messageId: 1, reasonCode: 0 });
  await untilCommits(store, before + 1);
  // The first wait is fulfilled, and the second PUBREC goes to the next batch before the first wait ends.
  store.flush();
  peer.connection(0).deliver({ cmd: 'pubrec', messageId: 2, reasonCode: 0 });
  await untilCommits(store, before + 2);
  await settle();
  expect(sent().slice(3)).toEqual(['pubrel 1']);
  store.flushInNextCommit();
  peer.connection(0).deliver({ cmd: 'pubrec', messageId: 3, reasonCode: 0 });
  await Promise.all(publishing);
  expect(sent().slice(3)).toEqual(['pubrel 1', 'pubrel 2', 'pubrel 3']);
});

test.each(['pubrec', 'pubrel'] as const)('an unknown-ID %s reply waits for an earlier PUBREL waiting on a commit', async (cmd) => {
  const { store, peer, session, sent } = await open({
    answer: (packet) => (packet.cmd === 'pubrel' && packet.messageId === 1 ? acknowledge(packet) : undefined),
  });
  const published = session.publish('a', 'x', { qos: 2 });
  await settle();
  store.flush();
  await settle();
  const before = store.commits();
  peer.connection(0).deliver({ cmd: 'pubrec', messageId: 1, reasonCode: 0 });
  await untilCommits(store, before + 1);
  peer.connection(0).deliver({ cmd, messageId: 9, reasonCode: 0 });
  await settle();
  expect(sent()).toEqual(['publish a qos 2 id 1']);
  store.flush();
  await published;
  await settle();
  store.flush();
  await settle();
  expect(sent().slice(1)).toEqual(['pubrel 1', cmd === 'pubrec' ? 'pubrel 9' : 'pubcomp 9']);
});

test('MQTT-4.3.3-6: the PUBREC of a publication is durable before its PUBREL', async () => {
  const { store, peer, session, sent } = await open({
    answer: (packet) => (packet.cmd === 'pubrel' ? acknowledge(packet) : undefined),
  });
  const first = track(session.publish('a', 'x', { qos: 2 }));
  const second = track(session.publish('b', 'x', { qos: 2 }));
  await settle();
  store.flush();
  await settle();
  expect(sent()).toEqual(['publish a qos 2 id 1', 'publish b qos 2 id 2']);
  peer.connection(0).deliver({ cmd: 'pubrec', messageId: 2, reasonCode: 0 });
  peer.connection(0).deliver({ cmd: 'pubrec', messageId: 1, reasonCode: 0 });
  await settle();
  expect(store.changes().slice(3)).toEqual(['received 2', 'received 1']);
  expect(store.durable()).toHaveLength(3);
  expect(sent()).toHaveLength(2);
  // A process that stops here sends each PUBLISH again. That is right, because no PUBREL has left.
  expect(restarted(store).inFlight).toEqual([stored('a', 1, 2), stored('b', 2, 2)]);
  store.flush();
  // A process that stops from here on sends PUBREL and never the PUBLISH, so the broker releases the message once.
  expect(restarted(store).inFlight).toEqual([
    { topic: 'b', messageId: 2, qos: 2, acknowledged: true },
    { topic: 'a', messageId: 1, qos: 2, acknowledged: true },
  ]);
  // MQTT-4.6.0-4: the PUBRELs leave in the order the PUBRECs arrived. The PUBCOMP ends the exchange without a wait.
  await Promise.all([first.promise, second.promise]);
  expect(sent().slice(2)).toEqual(['pubrel 2', 'pubrel 1']);
  expect(store.changes().slice(5)).toEqual(['completed 2', 'completed 1']);
  expect(store.durable()).toHaveLength(5);
});

test('MQTT-4.6.0-4: a PUBREL waits for the PUBREL of an earlier PUBREC, also when the store made both records durable at once', async () => {
  const { store, peer, session, sent } = await open({
    answer: (packet) => (packet.cmd === 'pubrel' ? acknowledge(packet) : undefined),
  });
  const first = session.publish('a', 'x', { qos: 2 });
  const second = session.publish('b', 'x', { qos: 2 });
  await settle();
  store.flush();
  await settle();
  peer.connection(0).deliver({ cmd: 'pubrec', messageId: 1, reasonCode: 0 });
  await settle();
  // The store fulfills the wait of the first PUBREC, and the second PUBREC arrives and becomes durable before that wait
  // resumes. Its commit then returns undefined.
  store.flush();
  peer.connection(0).deliver({ cmd: 'pubrec', messageId: 2, reasonCode: 0 });
  store.flush();
  await Promise.all([first, second]);
  expect(sent().slice(2)).toEqual(['pubrel 1', 'pubrel 2']);
});

test('MQTT-4.3.3-8 and MQTT-4.3.3-12: an inbound delivery is durable before its PUBREC, and its release before its PUBCOMP', async () => {
  const handled: string[] = [];
  const { store, peer, sent } = await open(
    {},
    {
      onMessage({ topic }: Readonly<{ topic: string }>) {
        handled.push(topic);
      },
    },
  );
  peer.connection(0).deliver(inbound(7));
  await settle();
  expect(handled).toEqual(['in']);
  expect(store.changes().slice(1)).toEqual(['delivered 7']);
  expect(store.durable()).toHaveLength(1);
  expect(sent()).toEqual([]);
  // A process that stops here has no record of the delivery. The broker has no PUBREC, so it sends the PUBLISH again,
  // and the handler runs again. Only this window, from the handler's return to the commit, can deliver twice.
  expect(restarted(store).phase(7)).toBeUndefined();
  store.flush();
  await settle();
  expect(sent()).toEqual(['pubrec 7']);
  expect(restarted(store).phase(7)).toBe('delivered');

  peer.connection(0).deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  await settle();
  expect(store.changes().slice(2)).toEqual(['released 7']);
  expect(store.durable()).toHaveLength(2);
  expect(sent()).toEqual(['pubrec 7']);
  // A process that stops here still holds the Packet Identifier. The broker has no PUBCOMP, so it cannot have given the
  // identifier to a new message.
  expect(restarted(store).phase(7)).toBe('delivered');
  store.flush();
  await settle();
  expect(sent()).toEqual(['pubrec 7', 'pubcomp 7']);
  expect(restarted(store).phase(7)).toBeUndefined();
});

test('a dropped message is a durable delivery before its PUBREC leaves', async () => {
  const { store, peer } = await open({}, { onMessage() {} });
  peer.connection(0).deliver(inbound(7));
  await settle();
  store.flush();
  await settle();
  expect(restarted(store).phase(7)).toBe('delivered');
  peer.connection(0).end();
  await settle();
  // This connection has no handler. The broker replaced the exchange, so it uses the identifier for a new message.
  const resumed = connect(store, { connack: () => ({ sessionPresent: true }) }, { cleanStart: false });
  await settle();
  await resumed.connecting.promise;
  resumed.peer.connection(0).deliver(inbound(7));
  await settle();
  expect(store.changes().slice(2)).toEqual(['released 7', 'delivered 7']);
  expect(resumed.peer.connection(0).frames).toEqual([]);
  store.flush();
  await settle();
  expect(resumed.peer.connection(0).frames).toEqual([[0x50, 2, 0, 7]]);
  // A restarted process answers the duplicate of this message with PUBREC, as this process would.
  expect(restarted(store).phase(7)).toBe('delivered');
});

test('a new message whose handler fails leaves no durable record of the message it replaced', async () => {
  const { store, peer } = await open({}, { onMessage() {} });
  peer.connection(0).deliver(inbound(7));
  await settle();
  store.flush();
  await settle();
  peer.connection(0).end();
  await settle();
  const resumed = connect(
    store,
    { connack: () => ({ sessionPresent: true }) },
    {
      cleanStart: false,
      onMessage() {
        throw new Error('the database is down');
      },
    },
  );
  await settle();
  await resumed.connecting.promise;
  resumed.peer.connection(0).deliver(inbound(7));
  await settle();
  store.flush();
  await settle();
  expect(resumed.peer.connection(0).frames.map(([type]: readonly number[]) => type)).not.toContain(0x50);
  // The broker sends the new message again with DUP. A record here would make the restarted process discard it.
  expect(restarted(store).phase(7)).toBeUndefined();
});

test('MQTT-4.6.0-3: the PUBREC of the next inbound message follows the PUBCOMP before it, also when its commit returns undefined', async () => {
  const handled: (number | undefined)[] = [];
  const { store, peer, sent } = await open(
    {},
    {
      receiveMaximum: 2,
      onMessage({ messageId }: Readonly<{ messageId?: number }>) {
        handled.push(messageId);
      },
    },
  );
  peer.connection(0).deliver(inbound(7));
  await settle();
  store.flush();
  await settle();
  expect(sent()).toEqual(['pubrec 7']);
  // The second message waits until the PUBCOMP of the first is written, so its handler and its commit come after that
  // write.
  peer.connection(0).deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  peer.connection(0).deliver(inbound(8));
  await settle();
  expect(handled).toEqual([7]);
  expect(sent()).toEqual(['pubrec 7']);
  // The store fulfills the wait of the PUBCOMP, and the commit of the second delivery returns undefined.
  store.flushInNextCommit();
  store.flush();
  await settle();
  expect(handled).toEqual([7, 8]);
  expect(sent()).toEqual(['pubrec 7', 'pubcomp 7', 'pubrec 8']);
});

test('a PUBREL that arrives while the PUBREC waits for its commit is a protocol error', async () => {
  const { store, peer, sent, ends } = await open({}, { onMessage() {} });
  peer.connection(0).deliver(inbound(7));
  await settle();
  expect(sent()).toEqual([]);
  peer.connection(0).deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  await settle();
  store.flush();
  await settle();
  expect(sent()).toEqual(['disconnect']);
  expect(ends).toMatchObject([{ error: { reasonCode: 0x82 } }]);
  // The record stays, so the resent PUBLISH gets its PUBREC without a second delivery.
  expect(restarted(store).phase(7)).toBe('delivered');
});

test('MQTT-3.3.4-9: a PUBCOMP that waits for its commit gives no place back in the Receive Maximum', async () => {
  const { store, peer, sent } = await open({}, { receiveMaximum: 1, onMessage() {} });
  peer.connection(0).deliver(inbound(7));
  await settle();
  store.flush();
  await settle();
  peer.connection(0).deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  await settle();
  expect(sent()).toEqual(['pubrec 7']);
  peer.connection(0).deliver(inbound(8));
  await settle();
  expect(sent()).toEqual(['pubrec 7', 'disconnect']);
});

test('MQTT-4.6.0-3: the PUBREC for a resent PUBLISH that an earlier connection delivered leaves before the PUBREC of a later message', async () => {
  const store = durableSession({ mode: 'hand' });
  const options: Options = { cleanStart: false, receiveMaximum: 2, onMessage() {} };
  const script: ExchangeScript = { connack: () => ({ sessionPresent: store.durable().length > 0 }) };
  const first = connect(store, script, options);
  await settle();
  store.flush();
  await first.connecting.promise;
  first.peer.connection(0).deliver(inbound(7));
  await settle();
  store.flush();
  await settle();
  // The PUBREC is lost with the connection.
  expect(first.peer.sent(0)).toEqual(['pubrec 7']);
  first.peer.connection(0).end();
  await settle();

  const second = connect(store, script, options);
  const session = await second.connecting.promise;
  // A change that is not durable yet, so the PUBREC of the resent PUBLISH waits for the next batch.
  void session.publish('p', 'x', { qos: 1 }).catch(() => {});
  await settle();
  second.peer.connection(0).deliver(inbound(7, true));
  await settle();
  expect(second.peer.sent(0)).toEqual([]);
  // The next message waits until that PUBREC is written. The store then makes its delivery durable inside its commit,
  // which returns undefined.
  second.peer.connection(0).deliver(inbound(8));
  await settle();
  expect(second.peer.sent(0)).toEqual([]);
  store.flush();
  store.flushInNextCommit();
  await settle();
  expect(second.peer.sent(0).filter((packet) => packet.startsWith('pubrec'))).toEqual(['pubrec 7', 'pubrec 8']);
  expect(second.peer.sent(0)).toContain('publish p qos 1 id 1');
});

test('MQTT-4.6.0-3: a PUBREC waits for an earlier wait that is still open when the one before both ended', async () => {
  const store = durableSession({ mode: 'hand' });
  const options: Options = { cleanStart: false, receiveMaximum: 2, onMessage() {} };
  const script: ExchangeScript = { connack: () => ({ sessionPresent: store.durable().length > 0 }) };
  const first = connect(store, script, options);
  await settle();
  store.flush();
  await first.connecting.promise;
  first.peer.connection(0).deliver(inbound(7));
  await settle();
  store.flush();
  await settle();
  first.peer.connection(0).end();
  await settle();

  const second = connect(store, script, options);
  const session = await second.connecting.promise;
  void session.publish('p', 'x', { qos: 1 }).catch(() => {});
  await settle();
  const before = store.commits();
  second.peer.connection(0).deliver(inbound(7, true));
  await untilCommits(store, before + 1);
  // The PUBREC of the resent PUBLISH is fulfilled. The next message is delivered once that PUBREC is written, and its
  // record goes to the next batch.
  store.flush();
  second.peer.connection(0).deliver(inbound(8));
  await untilCommits(store, before + 2);
  await settle();
  expect(second.peer.sent(0).filter((packet) => packet.startsWith('pubrec'))).toEqual(['pubrec 7']);
  // The store fulfills the wait of PUBREC 8 inside the commit of the next PUBREC, which then returns undefined.
  store.flushInNextCommit();
  second.peer.connection(0).deliver(inbound(7, true));
  await settle();
  expect(second.peer.sent(0).filter((packet) => packet.startsWith('pubrec'))).toEqual(['pubrec 7', 'pubrec 8', 'pubrec 7']);
});

test('the PUBCOMP for a PUBREL that arrives with the CONNACK of a resumed session waits for the release', async () => {
  const { store, peer, sent } = await open({}, { onMessage() {} });
  peer.connection(0).deliver(inbound(7));
  await settle();
  store.flush();
  await settle();
  expect(sent()).toEqual(['pubrec 7']);
  const reopened = store.reopen();
  const resumed = connect(
    reopened,
    {
      connack: () => ({ sessionPresent: true }),
      answer: ({ cmd }) => (cmd === 'connect' ? [{ cmd: 'pubrel', messageId: 7, reasonCode: 0 }] : undefined),
    },
    { cleanStart: false, onMessage() {} },
  );
  await settle();
  // The PUBREL reached the state before open() continued, and its PUBCOMP waits for the same commit as the session.
  expect(reopened.changes().at(-1)).toBe('released 7');
  expect(resumed.peer.sent(0)).toEqual([]);
  expect(resumed.connecting.settled).toBe(false);
  reopened.flush();
  await resumed.connecting.promise;
  await settle();
  expect(resumed.peer.sent(0)).toEqual(['pubcomp 7']);
  expect(restarted(reopened).phase(7)).toBeUndefined();
});

test('the PUBREC of a duplicate waits until the delivery that an earlier connection started is durable', async () => {
  const store = durableSession({ mode: 'hand' });
  let fulfill = (): void => {};
  const handler = new Promise<void>((resolve) => {
    fulfill = resolve;
  });
  const options: Options = { cleanStart: false, onMessage: async () => handler };
  const script: ExchangeScript = { connack: () => ({ sessionPresent: store.durable().length > 0 }) };
  const first = connect(store, script, options);
  await settle();
  store.flush();
  await first.connecting.promise;
  first.peer.connection(0).deliver(inbound(7));
  await settle();
  first.peer.connection(0).end();
  await settle();

  const second = connect(store, script, options);
  await second.connecting.promise;
  second.peer.connection(0).deliver(inbound(7, true));
  await settle();
  fulfill();
  await settle();
  expect(store.changes().slice(1)).toEqual(['delivered 7']);
  expect(store.durable()).toHaveLength(1);
  expect(second.peer.sent(0)).toEqual([]);
  store.flush();
  await settle();
  expect(second.peer.sent(0)).toEqual(['pubrec 7']);
});

function refusing(packet: ReadPacket): readonly Delivery[] | undefined {
  const { cmd, qos, messageId, topic } = packet;
  if (cmd !== 'publish' || messageId === undefined || topic !== 'refused') return acknowledge(packet);
  return [{ cmd: qos === 1 ? 'puback' : 'pubrec', messageId, reasonCode: 0x87 }];
}

test.each([
  [1, 'settle 1'],
  [2, 'received 1'],
] as const)('MQTT-4.4.0-2: a refusal at QoS %i is durable before publish() rejects', async (qos, change) => {
  const { store, session } = await open({ answer: refusing });
  const refused = track(session.publish('refused', 'x', { qos }));
  await settle();
  store.flush();
  await settle();
  expect(store.changes().slice(1)).toEqual(['record 1', change]);
  expect(store.durable()).toHaveLength(2);
  expect(refused.settled).toBe(false);
  // A process that stops here sends the publication again, and the caller was never told that the broker refused it.
  expect(restarted(store).inFlight).toEqual([stored('refused', 1, qos)]);
  store.flush();
  await expect(refused.promise).rejects.toMatchObject({ code: 'ERR_MQTT_REFUSED', reasonCode: 0x87, fatal: false });
  expect(restarted(store).inFlight).toEqual([]);
});

test.each([1, 2] as const)('drain expiry does not report an undurable QoS %i refusal', async (qos) => {
  const { store, session, sent } = await open({ answer: refusing });
  const refused = track(session.publish('refused', 'x', { qos }));
  await settle();
  store.flush();
  await settle();
  expect(refused.settled).toBe(false);
  const closing = session.disconnect({ drainTimeoutMs: 10 });
  await vi.advanceTimersByTimeAsync(10);
  expect(sent()).toEqual([`publish refused qos ${String(qos)} id 1`, 'disconnect']);
  expect(restarted(store).inFlight).toEqual([stored('refused', 1, qos)]);
  await expect(refused.promise).rejects.toMatchObject({ code: 'ERR_MQTT_TIMEOUT' });
  store.flush();
  await closing;
  expect(restarted(store).inFlight).toEqual([]);
});

test('a publication that the broker accepted resolves without a wait for the record of its PUBACK', async () => {
  const { store, session } = await open({ answer: acknowledge });
  const accepted = session.publish('a', 'x', { qos: 1 });
  await settle();
  store.flush();
  await accepted;
  expect(store.changes().slice(1)).toEqual(['record 1', 'settle 1']);
  expect(store.durable()).toHaveLength(2);
  // A process that stops here sends the PUBLISH again with DUP, which QoS 1 allows.
  expect(restarted(store).inFlight).toEqual([stored('a', 1, 1)]);
});

test('a publication that the write budget turned away is forgotten durably before publish() rejects', async () => {
  let buffered = 0;
  const { store, session, sent } = await open(
    { answer: acknowledge, buffered: () => buffered },
    { maxBufferedBytes: 64, reservedControlBytes: 16 },
  );
  buffered = 48;
  const refused = track(session.publish('a', 'hi', { qos: 1 }));
  await settle();
  store.flush();
  await settle();
  expect(store.changes().slice(1)).toEqual(['record 1', 'forget 1']);
  expect(store.durable()).toHaveLength(2);
  expect(refused.settled).toBe(false);
  expect(restarted(store).inFlight).toEqual([stored('a', 1, 1)]);
  store.flush();
  await expect(refused.promise).rejects.toThrow('write budget exceeded');
  expect(restarted(store).inFlight).toEqual([]);
  // The session stays open.
  buffered = 0;
  const next = session.publish('b', 'hi', { qos: 1 });
  await settle();
  store.flush();
  await next;
  expect(sent()).toEqual(['publish b qos 1 id 2']);
});

test('a session that ends while a publication waits for its record rejects the publish, with no unhandled rejection', async () => {
  const unhandled: unknown[] = [];
  const listener = (reason: unknown): void => {
    unhandled.push(reason);
  };
  process.on('unhandledRejection', listener);
  try {
    const { store, peer, session, ends, sent } = await open({ answer: acknowledge });
    const publishing = track(session.publish('a', 'x', { qos: 1 }));
    await settle();
    peer.connection(0).end();
    await expect(publishing.promise).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
    store.flush();
    // Node reports a rejection that nothing handled once the microtasks of a turn ran.
    for (let turn = 0; turn < 3; turn++)
      await new Promise<void>((resolve) => {
        setImmediate(resolve);
      });
    expect(unhandled).toEqual([]);
    expect(sent()).toEqual([]);
    // The publication has its Packet Identifier and its record, so the next connection of the session sends it.
    expect(ends).toMatchObject([{ kind: 'error', uncertain: [stored('a', 1, 1)] }]);
    expect(restarted(store).inFlight).toEqual([stored('a', 1, 1)]);
  } finally {
    process.off('unhandledRejection', listener);
  }
});

test('a session that ends while a PUBREL waits for the record of its PUBREC leaves no unhandled rejection', async () => {
  const unhandled: unknown[] = [];
  const listener = (reason: unknown): void => {
    unhandled.push(reason);
  };
  process.on('unhandledRejection', listener);
  try {
    const { store, peer, session, ends, sent } = await open({ answer: acknowledge });
    const publishing = track(session.publish('a', 'x', { qos: 2 }));
    await settle();
    store.flush();
    await settle();
    expect(store.changes().at(-1)).toBe('received 1');
    peer.connection(0).end();
    await expect(publishing.promise).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
    store.flush();
    for (let turn = 0; turn < 3; turn++)
      await new Promise<void>((resolve) => {
        setImmediate(resolve);
      });
    expect(unhandled).toEqual([]);
    expect(sent()).toEqual(['publish a qos 2 id 1']);
    expect(ends).toMatchObject([{ kind: 'error', uncertain: [{ topic: 'a', messageId: 1, qos: 2, acknowledged: true }] }]);
  } finally {
    process.off('unhandledRejection', listener);
  }
});

test('a store that fails after the session ended leaves no unhandled rejection', async () => {
  const unhandled: unknown[] = [];
  const listener = (reason: unknown): void => {
    unhandled.push(reason);
  };
  process.on('unhandledRejection', listener);
  try {
    const { store, peer, session, ends } = await open();
    const written = track(session.publish('a', 'x', { qos: 1 }));
    await settle();
    store.flush();
    await settle();
    // The second publication waits for its record while the first waits for its PUBACK.
    const waiting = track(session.publish('b', 'x', { qos: 1 }));
    await settle();
    peer.connection(0).end();
    await expect(written.promise).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
    await expect(waiting.promise).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
    store.fail(new Error('The disk is gone'));
    for (let turn = 0; turn < 3; turn++)
      await new Promise<void>((resolve) => {
        setImmediate(resolve);
      });
    expect(unhandled).toEqual([]);
    expect(ends).toMatchObject([{ kind: 'error', error: { code: 'ERR_MQTT_TRANSPORT' } }]);
  } finally {
    process.off('unhandledRejection', listener);
  }
});

test('MQTT-3.14.4-1: a store that fails after disconnect() wrote DISCONNECT writes nothing more and closes nothing again', async () => {
  const { store, peer, session, ends, sent } = await open({ answer: acknowledge });
  const publishing = track(session.publish('a', 'x', { qos: 1 }));
  await settle();
  const closing = track(session.disconnect({ drain: false }));
  await settle();
  expect(sent()).toEqual(['disconnect']);
  expect(peer.connection(0).closes).toEqual([false]);
  const failure = new Error('The disk is gone');
  store.fail(failure);
  // The last changes are not durable, and disconnect() says so.
  await expect(closing.promise).rejects.toBe(failure);
  await settle();
  expect(sent()).toEqual(['disconnect']);
  expect(peer.connection(0).closes).toEqual([false]);
  await expect(publishing.promise).rejects.toMatchObject({ code: 'ERR_MQTT_CLOSING' });
  expect(ends).toEqual([{ kind: 'disconnect' }]);
});

test('disconnect() rejects with a fatal copy when the store fails with a non-fatal MqttError after DISCONNECT', async () => {
  const { store, session } = await open({ answer: acknowledge });
  const publishing = session.publish('a', 'x', { qos: 1 });
  await settle();
  store.flush();
  await publishing;
  const closing = track(session.disconnect());
  await settle();
  const failure = new MqttError('ERR_MQTT_CAPACITY', 'The store is full', { fatal: false });
  store.fail(failure);
  await expect(closing.promise).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY', fatal: true, cause: failure });
});

test('MQTT-3.14.4-1: a store that fails while DISCONNECT is written ends the session without a second DISCONNECT', async () => {
  const { store, peer, session, ends, sent } = await open({ answer: acknowledge, hold: ({ cmd }) => cmd === 'disconnect' });
  const publishing = track(session.publish('a', 'x', { qos: 1 }));
  await settle();
  const closing = track(session.disconnect({ drain: false }));
  await settle();
  expect(sent()).toEqual(['disconnect']);
  const failure = new Error('The disk is gone');
  store.fail(failure);
  await settle();
  expect(sent()).toEqual(['disconnect']);
  expect(peer.connection(0).closes).toEqual([true]);
  await expect(closing.promise).rejects.toBe(failure);
  await expect(publishing.promise).rejects.toBe(failure);
  expect(ends).toMatchObject([{ kind: 'error', error: failure }]);
});

test.each([1, 2] as const)('a QoS %i PUBLISH gets a full operation timeout after its commit', async (qos) => {
  const { store, peer, session, sent, ends } = await open({}, { timeoutMs: 1000 });
  const publishing = track(session.publish('a', 'x', { qos }));
  await vi.advanceTimersByTimeAsync(700);
  expect(sent()).toEqual([]);
  store.flush();
  await settle();
  expect(sent()).toEqual([`publish a qos ${String(qos)} id 1`]);
  await vi.advanceTimersByTimeAsync(700);
  expect(ends).toEqual([]);
  const connection = peer.connection(0);
  connection.deliver({ cmd: qos === 1 ? 'puback' : 'pubrec', messageId: 1, reasonCode: 0 });
  if (qos === 2) {
    await settle();
    store.flush();
    await settle();
    connection.deliver({ cmd: 'pubcomp', messageId: 1, reasonCode: 0 });
  }
  await expect(publishing.promise).resolves.toEqual({ reasonCode: 0 });
});

test('a PUBREL gets a full operation timeout after the PUBREC commit', async () => {
  const { store, peer, session, sent, ends } = await open({}, { timeoutMs: 1000 });
  const publishing = track(session.publish('a', 'x', { qos: 2 }));
  store.flush();
  await settle();
  const connection = peer.connection(0);
  connection.deliver({ cmd: 'pubrec', messageId: 1, reasonCode: 0 });
  await vi.advanceTimersByTimeAsync(700);
  expect(sent()).toEqual(['publish a qos 2 id 1']);
  store.flush();
  await settle();
  expect(sent()).toEqual(['publish a qos 2 id 1', 'pubrel 1']);
  await vi.advanceTimersByTimeAsync(700);
  expect(ends).toEqual([]);
  connection.deliver({ cmd: 'pubcomp', messageId: 1, reasonCode: 0 });
  await expect(publishing.promise).resolves.toEqual({ reasonCode: 0 });
});

test.each(['puback', 'pubrec', 'pubcomp'] as const)('the wait for %s expires one timeout after the commit', async (reply) => {
  const { store, peer, session, ends } = await open({}, { timeoutMs: 1000 });
  const publishing = track(session.publish('a', 'x', { qos: reply === 'puback' ? 1 : 2 }));
  if (reply === 'pubcomp') {
    store.flush();
    await settle();
    peer.connection(0).deliver({ cmd: 'pubrec', messageId: 1, reasonCode: 0 });
  }
  await vi.advanceTimersByTimeAsync(700);
  store.flush();
  await vi.advanceTimersByTimeAsync(999);
  expect(ends).toEqual([]);
  await vi.advanceTimersByTimeAsync(1);
  await expect(publishing.promise).rejects.toMatchObject({ code: 'ERR_MQTT_TIMEOUT' });
});

test('the time limit of a resent PUBREL ends with its PUBCOMP', async () => {
  const { store, peer, session } = await open({}, { timeoutMs: 1000 });
  const interrupted = track(session.publish('a', 'x', { qos: 2 }));
  store.flush();
  await settle();
  peer.connection(0).deliver({ cmd: 'pubrec', messageId: 1, reasonCode: 0 });
  await settle();
  store.flush();
  await settle();
  peer.connection(0).end();
  await expect(interrupted.promise).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  const reopened = store.reopen();
  const resumed = connect(
    reopened,
    { connack: () => ({ sessionPresent: true }) },
    { cleanStart: false, keepAliveSeconds: 0, timeoutMs: 1000 },
  );
  await settle();
  reopened.flush();
  await resumed.connecting.promise;
  expect(resumed.peer.sent(0)).toEqual(['pubrel 1']);
  await vi.advanceTimersByTimeAsync(700);
  resumed.peer.connection(0).deliver({ cmd: 'pubcomp', messageId: 1, reasonCode: 0 });
  await vi.advanceTimersByTimeAsync(3000);
  expect(resumed.ends).toEqual([]);
  expect(reopened.binding.state.inFlight).toEqual([]);
});

test('a commit that outlasts the operation timeout ends the session, and no PUBLISH is written', async () => {
  const { store, session, ends, sent } = await open({ answer: acknowledge }, { timeoutMs: 50 });
  const publishing = track(session.publish('a', 'x', { qos: 1 }));
  await settle();
  await vi.advanceTimersByTimeAsync(50);
  await expect(publishing.promise).rejects.toMatchObject({ code: 'ERR_MQTT_TIMEOUT' });
  expect(ends).toMatchObject([{ kind: 'error', error: { code: 'ERR_MQTT_TIMEOUT' } }]);
  expect(restarted(store).inFlight).toEqual([]);
  // The write reaches the storage after all.
  store.flush();
  await settle();
  expect(sent()).toEqual([]);
  expect(restarted(store).inFlight).toEqual([stored('a', 1, 1)]);
});

test('a restarted process sends what its store holds, with DUP and the stored Packet Identifier', async () => {
  const { store, session, ends } = await open({});
  const lost = track(session.publish('a', 'x', { qos: 1 }));
  await settle();
  store.flush();
  await settle();
  const reopened = store.reopen();
  const { peer, connecting } = connect(
    reopened,
    { connack: () => ({ sessionPresent: true }), answer: acknowledge },
    { cleanStart: false },
  );
  // Nothing changed in the store, so nothing waits.
  await connecting.promise;
  await settle();
  expect(peer.sent(0)).toEqual(['publish a qos 1 id 1 dup']);
  expect(reopened.changes().at(-1)).toBe('settle 1');
  expect(ends).toEqual([]);
  expect(lost.settled).toBe(false);
});

test('a store that fails while the record of a publication is written ends the session with its error', async () => {
  const { store, peer, session, ends, sent } = await open({ answer: acknowledge });
  const publishing = track(session.publish('a', 'x', { qos: 1 }));
  await settle();
  const failure = new Error('The disk is gone');
  store.fail(failure);
  await expect(publishing.promise).rejects.toBe(failure);
  await settle();
  // DISCONNECT with reason 0 leaves the broker's session to the connection that follows.
  expect(sent()).toEqual(['disconnect']);
  expect(peer.connection(0).frames.at(-1)).toEqual([0xe0, 0]);
  expect(ends).toMatchObject([{ kind: 'error', error: failure }]);
  await expect(session.publish('b', 'x')).rejects.toBe(failure);
});

test('a store that fails while the PUBREC of a publication is written ends the session without a PUBREL', async () => {
  const { store, session, ends, sent } = await open({ answer: acknowledge });
  const publishing = track(session.publish('a', 'x', { qos: 2 }));
  await settle();
  store.flush();
  await settle();
  expect(store.changes().at(-1)).toBe('received 1');
  const failure = new Error('The disk is gone');
  store.fail(failure);
  await expect(publishing.promise).rejects.toBe(failure);
  await settle();
  expect(sent()).toEqual(['publish a qos 2 id 1', 'disconnect']);
  expect(ends).toMatchObject([
    { kind: 'error', error: failure, uncertain: [{ topic: 'a', messageId: 1, qos: 2, acknowledged: true }] },
  ]);
});

test('a store that fails while an inbound delivery is written ends the session without a PUBREC', async () => {
  const { store, peer, ends, sent } = await open({}, { onMessage() {} });
  peer.connection(0).deliver(inbound(7));
  await settle();
  const failure = new Error('The disk is gone');
  store.fail(failure);
  await settle();
  expect(sent()).toEqual(['disconnect']);
  expect(ends).toMatchObject([{ kind: 'error', error: failure }]);
});

test('a store that fails while the release of an inbound message is written ends the session without a PUBCOMP', async () => {
  const { store, peer, ends, sent } = await open({}, { onMessage() {} });
  peer.connection(0).deliver(inbound(7));
  await settle();
  store.flush();
  await settle();
  peer.connection(0).deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  await settle();
  const failure = new Error('The disk is gone');
  store.fail(failure);
  await settle();
  expect(sent()).toEqual(['pubrec 7', 'disconnect']);
  expect(ends).toMatchObject([{ kind: 'error', error: failure }]);
});

test('a store that fails while a new session is written rejects connect() with its error', async () => {
  const store = durableSession({ mode: 'hand' });
  const { peer, connecting } = connect(store, {});
  await settle();
  const failure = new Error('The disk is gone');
  store.fail(failure);
  await expect(connecting.promise).rejects.toBe(failure);
  expect(peer.sent(0)).toEqual(['disconnect']);
});

test('disconnect() resolves once the last changes are durable, and the state can be claimed before that', async () => {
  const { store, session, sent } = await open({ answer: acknowledge });
  const publishing = session.publish('a', 'x', { qos: 1 });
  await settle();
  store.flush();
  await publishing;
  const closing = track(session.disconnect());
  await settle();
  expect(sent()).toEqual(['publish a qos 1 id 1', 'disconnect']);
  expect(store.durable()).toEqual(['session started', 'record 1']);
  expect(closing.settled).toBe(false);
  const lease = store.binding.claim('client');
  expect(lease).not.toBeInstanceOf(MqttError);
  store.flush();
  await closing.promise;
  expect(store.durable()).toEqual(['session started', 'record 1', 'settle 1']);
});

test('disconnect() waits for the last changes no longer than the operation timeout', async () => {
  const { store, peer, session, sent } = await open({ answer: acknowledge }, { timeoutMs: 50 });
  const publishing = session.publish('a', 'x', { qos: 1 });
  await settle();
  store.flush();
  await publishing;
  const closing = track(session.disconnect());
  await settle();
  expect(sent()).toEqual(['publish a qos 1 id 1', 'disconnect']);
  await vi.advanceTimersByTimeAsync(49);
  expect(closing.settled).toBe(false);
  await vi.advanceTimersByTimeAsync(1);
  await expect(closing.promise).rejects.toMatchObject({ code: 'ERR_MQTT_TIMEOUT', fatal: true });
  expect(store.durable()).toEqual(['session started', 'record 1']);
  // The commit can still finish. It writes nothing and closes nothing.
  store.flush();
  await settle();
  expect(sent()).toEqual(['publish a qos 1 id 1', 'disconnect']);
  expect(peer.connection(0).closes).toEqual([false]);
});

test.each([
  ['a second CONNACK', [0x20, 3, 0, 0, 0], ['pubrec 7', 'disconnect']],
  ['a DISCONNECT of the broker', [0xe0, 0], ['pubrec 7']],
] as const)('no PUBCOMP leaves once %s ended the session while the release was not durable', async (_, ending, wire) => {
  const { store, peer, sent } = await open({}, { onMessage() {} });
  peer.connection(0).deliver(inbound(7));
  await settle();
  store.flush();
  await settle();
  expect(sent()).toEqual(['pubrec 7']);
  const commits = store.commits();
  peer.connection(0).deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  peer.connection(0).deliverBytes(ending);
  await settle();
  expect(sent()).toEqual(wire);
  // A session that ended commits nothing more.
  expect(store.commits()).toBe(commits);
  store.flush();
  await settle();
  expect(sent()).toEqual(wire);
});

test('MQTT-3.14.4-1: no PUBLISH follows a DISCONNECT that became due while its record was written', async () => {
  const { store, peer, session, sent } = await open({ answer: acknowledge, hold: ({ cmd }) => cmd === 'disconnect' });
  const publishing = track(session.publish('a', 'x', { qos: 1 }));
  await settle();
  const closing = track(session.disconnect({ drain: false }));
  await settle();
  // The DISCONNECT write is pending, and the record becomes durable now.
  store.flush();
  await settle();
  expect(sent()).toEqual(['disconnect']);
  peer.releaseWrites();
  await settle();
  store.flush();
  await closing.promise;
  await expect(publishing.promise).rejects.toMatchObject({ code: 'ERR_MQTT_CLOSING' });
  expect(sent()).toEqual(['disconnect']);
  // The record stays for the next connection of the session.
  expect(restarted(store).inFlight).toEqual([stored('a', 1, 1)]);
});

test('MQTT-3.14.4-1: no PUBCOMP follows a DISCONNECT that became due while the release was written', async () => {
  const { store, peer, session, ends, sent } = await open({ hold: ({ cmd }) => cmd === 'disconnect' }, { onMessage() {} });
  peer.connection(0).deliver(inbound(7));
  await settle();
  store.flush();
  await settle();
  peer.connection(0).deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  await settle();
  const closing = track(session.disconnect({ drain: false }));
  await settle();
  store.flush();
  await settle();
  expect(sent()).toEqual(['pubrec 7', 'disconnect']);
  peer.releaseWrites();
  await closing.promise;
  expect(sent()).toEqual(['pubrec 7', 'disconnect']);
  expect(ends).toEqual([{ kind: 'disconnect' }]);
});

test('the drain commits a delivery and its release before sending PUBREC and PUBCOMP', async () => {
  const gate = Promise.withResolvers<void>();
  const { session, store, peer, sent } = await open({}, { onMessage: async () => gate.promise });
  const remote = peer.connection(0);
  const publishing = session.publish('out', 'x', { qos: 1 });
  await settle();
  store.flush();
  await settle();
  remote.deliver(inbound(7));
  const closing = session.disconnect();
  gate.resolve();
  await settle();
  expect(sent()).toEqual(['publish out qos 1 id 1']);
  store.flush();
  await settle();
  expect(sent().slice(1)).toEqual(['pubrec 7']);
  expect(restarted(store).phase(7)).toBe('delivered');
  remote.deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  await settle();
  expect(sent().slice(1)).toEqual(['pubrec 7']);
  store.flush();
  await settle();
  expect(restarted(store).phase(7)).toBeUndefined();
  remote.deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await settle();
  store.flush();
  await Promise.all([publishing, closing]);
  expect(sent().slice(1)).toEqual(['pubrec 7', 'pubcomp 7', 'disconnect']);
});

test('unknown identifiers still get their replies before DISCONNECT when no commit is pending', async () => {
  const { session, peer } = await open();
  const remote = peer.connection(0);
  const closing = session.disconnect();
  remote.deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  remote.deliver({ cmd: 'pubrec', messageId: 8, reasonCode: 0 });
  await closing;
  expect(remote.frames).toEqual([
    [0x70, 3, 0, 7, 0x92],
    [0x62, 3, 0, 8, 0x92],
    [0xe0, 0],
  ]);
});

test('the last PUBCOMP can still commit during the drain without an outbound publication', async () => {
  const { session, peer, store, sent } = await open({}, { onMessage() {} });
  const remote = peer.connection(0);
  remote.deliver(inbound(7));
  await settle();
  store.flush();
  await settle();
  const closing = session.disconnect();
  remote.deliver({ cmd: 'pubrel', messageId: 7, reasonCode: 0 });
  await settle();
  expect(sent()).toEqual(['pubrec 7']);
  store.flush();
  await closing;
  expect(sent()).toEqual(['pubrec 7', 'pubcomp 7', 'disconnect']);
});

test('a pending delivery commit cannot extend the drain deadline', async () => {
  const { session, peer, store, sent } = await open({}, { onMessage() {} });
  const publishing = session.publish('out', 'x', { qos: 1 });
  await settle();
  store.flush();
  await settle();
  peer.connection(0).deliver(inbound(7));
  await settle();
  const closing = session.disconnect({ drainTimeoutMs: 10 });
  await vi.advanceTimersByTimeAsync(5);
  peer.connection(0).deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await publishing;
  await vi.advanceTimersByTimeAsync(4);
  expect(sent().slice(1)).toEqual([]);
  await vi.advanceTimersByTimeAsync(1);
  expect(sent().slice(1)).toEqual(['disconnect']);
  store.flush();
  await closing;
  expect(sent().slice(1)).toEqual(['disconnect']);
});

test('parallel replies wait for durable QoS 2 delivery even when a later QoS 1 handler already fulfilled', async () => {
  const first = Promise.withResolvers<void>();
  const { peer, sent, store, session } = await open(
    {},
    {
      delivery: parallel(3),
      async onMessage({ messageId }: Readonly<{ messageId?: number }>) {
        if (messageId === 1) await first.promise;
      },
    },
  );
  const wire = peer.connection(0);
  wire.deliver(inbound(1));
  wire.deliver({ cmd: 'publish', topic: 'in', payload: 'x', qos: 1, messageId: 2 });
  wire.deliver(inbound(3));
  await settle();
  expect(sent()).toEqual([]);
  // The earlier handler is still running. A process restart can already remember the later success.
  expect(store.commits()).toBe(2);
  store.flush();
  await settle();
  expect(restarted(store).phase(3)).toBe('delivered');
  expect(sent()).toEqual([]);
  first.resolve();
  await settle();
  expect(sent()).toEqual([]);
  expect(restarted(store).phase(1)).toBeUndefined();
  store.flush();
  await vi.advanceTimersByTimeAsync(0);
  expect(restarted(store).phase(1)).toBe('delivered');
  expect(restarted(store).phase(3)).toBe('delivered');
  expect(sent()).toEqual(['pubrec 1', 'puback 2', 'pubrec 3']);
  const closing = session.disconnect();
  await settle();
  store.flush();
  await closing;
});

test('a later QoS 2 commit failure ends the connection while the first handler is still running', async () => {
  const first = Promise.withResolvers<void>();
  const { peer, sent, store, ends } = await open(
    {},
    {
      delivery: parallel(2),
      async onMessage({ messageId }: Readonly<{ messageId?: number }>) {
        if (messageId === 1) await first.promise;
      },
    },
  );
  peer.connection(0).deliver(inbound(1));
  peer.connection(0).deliver(inbound(2));
  await untilCommits(store, 2);
  store.fail(new MqttError('ERR_MQTT_SESSION_STORE', 'commit failed'));
  await vi.advanceTimersByTimeAsync(0);
  expect(ends).toMatchObject([{ kind: 'error', error: { code: 'ERR_MQTT_SESSION_STORE' } }]);
  first.resolve();
  await settle();
  expect(sent()).toEqual(['disconnect']);
});
