// Checks the scripted broker against MQTT 5 through its byte transport. Run from the repository root after installing
// the packed tarball into playground.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { setImmediate as macrotask } from 'node:timers/promises';
import { encodePacket, PacketDecoder } from 'durable-mqtt/codec';
import { withJoinedWrites } from 'durable-mqtt/portable';
import { matches, scriptedBroker } from '../src/scripted.ts';

const context = { signal: new AbortController().signal, timeoutMs: 1000 };
const empty = new Uint8Array(0);
const text = new TextDecoder();

/** A scripted broker and the client side of its connections. */
function harness() {
  const broker = scriptedBroker();
  /** Opens a connection, sends CONNECT and returns the writer with the packets the broker sends. */
  const connect = async (withWill = false, receiveMaximum = 65_535, offerMethod = false, willProperties = {}) => {
    const decoder = new PacketDecoder();
    /** @type {import('durable-mqtt/codec').WirePacket[]} */
    const received = [];
    const writer = await broker.transport.open(
      {
        bytes(chunk) {
          received.push(...decoder.push(chunk));
        },
        end() {},
        fail() {},
      },
      context,
    );
    const will = { topic: 'status', payload: new TextEncoder().encode('offline'), retain: true, ...willProperties };
    await writer.write(
      encodePacket({
        cmd: 'connect',
        clientId: 'test',
        receiveMaximum,
        authenticationMethod: offerMethod ? 'example' : undefined,
        ...(withWill ? { will } : {}),
      }),
    );
    return { writer, received };
  };
  /** The retained messages that a new connection receives for the filter `#`. */
  const retained = async () => {
    const { writer, received } = await connect();
    await writer.write(encodePacket({ cmd: 'subscribe', messageId: 1, topics: ['#'], qos: 1 }));
    await macrotask();
    await writer.write(encodePacket({ cmd: 'disconnect', reasonCode: 0 }));
    await writer.close(false);
    const found = [];
    for (const packet of received)
      if (packet.cmd === 'publish') found.push(`${packet.topic} ${text.decode(packet.payload)} retain=${String(packet.retain)}`);
    return found;
  };
  return { broker, connect, retained };
}

await test('reads every packet of a joined write in order', async () => {
  const { writer, received } = await harness().connect();
  const joined = withJoinedWrites(writer);
  const ping = encodePacket({ cmd: 'pingreq' });
  const writes = [joined.write(ping), joined.write(ping), joined.write(ping)];
  await Promise.all(writes);
  await macrotask();
  assert.deepEqual(
    received.map((packet) => packet.cmd),
    ['connack', 'pingresp', 'pingresp', 'pingresp'],
  );
  await joined.close(false);
});

await test('a topic filter matches as MQTT 4.7 defines', () => {
  assert.equal(matches('a/#', 'a'), true);
  assert.equal(matches('a/#', 'a/b/c'), true);
  assert.equal(matches('a/+', 'a/b'), true);
  assert.equal(matches('a/+', 'a'), false);
  assert.equal(matches('a/+', 'a/b/c'), false);
  assert.equal(matches('#', '$SYS/uptime'), false);
  assert.equal(matches('+/uptime', '$SYS/uptime'), false);
  assert.equal(matches('$SYS/#', '$SYS/uptime'), true);
});

await test('forwards the properties of a message at every QoS, also when it is retained or a Will', async () => {
  const { broker, connect } = harness();
  const properties = {
    payloadFormatIndicator: 1,
    contentType: 'text/plain',
    responseTopic: 'back/1',
    correlationData: Uint8Array.of(1, 2),
    userProperties: [['key', 'value']],
  };
  const { writer, received } = await connect();
  await writer.write(encodePacket({ cmd: 'subscribe', messageId: 1, topics: ['t'], qos: 2 }));
  for (const qos of [0, 1, 2])
    await writer.write(
      encodePacket({
        cmd: 'publish',
        topic: 't',
        payload: empty,
        ...(qos === 0 ? {} : { qos, messageId: qos }),
        ...properties,
        // The interval counts down in a broker, and this one does not keep time.
        messageExpiryInterval: 5,
      }),
    );
  await writer.write(encodePacket({ cmd: 'publish', topic: 'kept', payload: Uint8Array.of(1), retain: true, ...properties }));
  await writer.write(encodePacket({ cmd: 'subscribe', messageId: 2, topics: ['kept'], qos: 0 }));
  await macrotask();
  const seen = received.filter((packet) => packet.cmd === 'publish');
  assert.deepEqual(
    seen.map(({ topic, qos = 0 }) => [topic, qos]),
    [
      ['t', 0],
      ['t', 1],
      ['t', 2],
      ['kept', 0],
    ],
  );
  // The connection that sent the Will is gone, so the retained copy shows what the broker kept.
  assert.equal(broker.drop(), true);
  await connect(true, undefined, false, properties);
  assert.equal(broker.drop(), true);
  const observer = await connect();
  await observer.writer.write(encodePacket({ cmd: 'subscribe', messageId: 1, topics: ['status'], qos: 0 }));
  await macrotask();
  const wills = observer.received.filter((packet) => packet.cmd === 'publish');
  assert.equal(wills.length, 1);
  for (const { payloadFormatIndicator, contentType, responseTopic, correlationData, userProperties } of [...seen, ...wills])
    assert.deepEqual(
      {
        payloadFormatIndicator,
        contentType,
        responseTopic,
        correlationData: Uint8Array.from(correlationData ?? []),
        userProperties: userProperties?.map(([name, value]) => [name, value]),
      },
      properties,
    );
});

await test('the Packet Identifier of a delivery runs from 1 to 65,535 and then starts at 1 again', async () => {
  const { writer, received } = await harness().connect();
  await writer.write(encodePacket({ cmd: 'subscribe', messageId: 1, topics: ['t'], qos: 1 }));
  for (let count = 0; count < 65_537; count++) {
    await writer.write(encodePacket({ cmd: 'publish', topic: 't', payload: empty, qos: 1, messageId: 1 }));
    await writer.write(encodePacket({ cmd: 'puback', messageId: (count % 65_535) + 1, reasonCode: 0 }));
  }
  await macrotask();
  const identifiers = [];
  for (const packet of received) if (packet.cmd === 'publish' && packet.qos === 1) identifiers.push(packet.messageId);
  assert.equal(identifiers.length, 65_537);
  assert.deepEqual(identifiers.slice(65_533), [65_534, 65_535, 1, 2]);
  assert.equal(new Set(identifiers.slice(0, 65_535)).size, 65_535);
});

await test('a delivery takes the lower of the granted and the published QoS', async () => {
  const { writer, received } = await harness().connect();
  await writer.write(encodePacket({ cmd: 'subscribe', messageId: 1, topics: ['low'], qos: 0 }));
  await writer.write(encodePacket({ cmd: 'subscribe', messageId: 2, topics: ['high'], qos: 1 }));
  await writer.write(encodePacket({ cmd: 'publish', topic: 'low', payload: empty, qos: 1, messageId: 3 }));
  await writer.write(encodePacket({ cmd: 'publish', topic: 'high', payload: empty }));
  await writer.write(encodePacket({ cmd: 'publish', topic: 'high', payload: empty, qos: 1, messageId: 4 }));
  await writer.write(encodePacket({ cmd: 'publish', topic: 'high', payload: empty, qos: 2, messageId: 5 }));
  await writer.write(encodePacket({ cmd: 'subscribe', messageId: 6, topics: ['high'], qos: 2 }));
  await writer.write(encodePacket({ cmd: 'publish', topic: 'high', payload: empty, qos: 2, messageId: 7 }));
  await macrotask();
  const deliveries = [];
  for (const packet of received) {
    if (packet.cmd === 'publish') deliveries.push(`${packet.topic} ${String(packet.qos ?? 0)}`);
  }
  assert.deepEqual(deliveries, ['low 0', 'high 0', 'high 1', 'high 1', 'high 2']);
});

await test('a QoS 2 exchange runs in both directions and a repeated PUBLISH is not delivered twice', async () => {
  const { writer, received } = await harness().connect();
  await writer.write(encodePacket({ cmd: 'subscribe', messageId: 1, topics: ['t'], qos: 2 }));
  const publish = { cmd: 'publish', topic: 't', payload: empty, qos: 2, messageId: 9 };
  await writer.write(encodePacket(publish));
  await writer.write(encodePacket({ ...publish, dup: true }));
  await writer.write(encodePacket({ cmd: 'pubrel', messageId: 9, reasonCode: 0 }));
  await writer.write(encodePacket({ cmd: 'pubrel', messageId: 9, reasonCode: 0 }));
  await writer.write(encodePacket({ cmd: 'pubrec', messageId: 1, reasonCode: 0 }));
  await writer.write(encodePacket({ cmd: 'pubcomp', messageId: 1, reasonCode: 0 }));
  await macrotask();
  const seen = [];
  for (const packet of received)
    if (packet.cmd !== 'connack' && packet.cmd !== 'suback' && 'messageId' in packet)
      seen.push(`${packet.cmd} ${String(packet.messageId)}${'reasonCode' in packet ? ` ${String(packet.reasonCode)}` : ''}`);
  assert.deepEqual(seen, ['pubrec 9 0', 'publish 1', 'pubrec 9 0', 'pubcomp 9 0', 'pubcomp 9 146', 'pubrel 1 0']);
});

await test('the broker sends no more unacknowledged messages than the Receive Maximum', async () => {
  const { writer, received } = await harness().connect(false, 2);
  const delivered = () => {
    let count = 0;
    for (const packet of received) if (packet.cmd === 'publish') count += 1;
    return count;
  };
  await writer.write(encodePacket({ cmd: 'subscribe', messageId: 1, topics: ['t'], qos: 2 }));
  for (const [messageId, qos] of /** @type {const} */ ([
    [1, 1],
    [2, 2],
    [3, 1],
    [4, 1],
  ]))
    await writer.write(encodePacket({ cmd: 'publish', topic: 't', payload: empty, qos, messageId }));
  await macrotask();
  assert.equal(delivered(), 2);
  await writer.write(encodePacket({ cmd: 'pubrec', messageId: 2, reasonCode: 0 }));
  await macrotask();
  assert.equal(delivered(), 2, 'PUBREC does not end a QoS 2 delivery');
  await writer.write(encodePacket({ cmd: 'pubcomp', messageId: 2, reasonCode: 0 }));
  await macrotask();
  assert.equal(delivered(), 3);
  await writer.write(encodePacket({ cmd: 'puback', messageId: 1, reasonCode: 0 }));
  await macrotask();
  assert.equal(delivered(), 4);
});

await test('the subscription options and the Subscription Identifier decide each delivery', async () => {
  const { writer, received } = await harness().connect();
  const payload = new TextEncoder().encode('on');
  const publish = encodePacket({ cmd: 'publish', topic: 't', payload, retain: true });
  await writer.write(publish);
  /** The deliveries of a subscription, first the stored message and then a new one. */
  const deliveries = async (/** @type {Readonly<Record<string, boolean | number>>} */ options) => {
    received.length = 0;
    await writer.write(encodePacket({ cmd: 'subscribe', messageId: 1, topics: ['t'], ...options }));
    await writer.write(publish);
    await macrotask();
    const seen = [];
    for (const packet of received)
      if (packet.cmd === 'publish') seen.push(`retain=${String(packet.retain)} ids=${String(packet.subscriptionIdentifiers)}`);
    return seen;
  };
  const stored = 'retain=true ids=undefined';
  const live = 'retain=false ids=undefined';
  assert.deepEqual(await deliveries({ retainHandling: 1, subscriptionIdentifier: 7 }), ['retain=true ids=7', 'retain=false ids=7']);
  assert.deepEqual(await deliveries({ retainHandling: 1 }), [live]);
  assert.deepEqual(await deliveries({ retainHandling: 2 }), [live]);
  assert.deepEqual(await deliveries({ retainHandling: 0 }), [stored, live]);
  assert.deepEqual(await deliveries({ retainHandling: 2, retainAsPublished: true }), ['retain=true ids=undefined']);
  assert.deepEqual(await deliveries({ noLocal: true }), []);
});

await test('a retained message stays until an empty retained payload removes it', async () => {
  const { connect, retained } = harness();
  const payload = new TextEncoder().encode('on');
  const first = await connect();
  await first.writer.write(encodePacket({ cmd: 'publish', topic: 'kept', payload, retain: true }));
  await first.writer.write(encodePacket({ cmd: 'publish', topic: 'not-kept', payload }));
  await first.writer.write(encodePacket({ cmd: 'disconnect', reasonCode: 0 }));
  await first.writer.close(false);
  assert.deepEqual(await retained(), ['kept on retain=true']);
  const second = await connect();
  await second.writer.write(encodePacket({ cmd: 'publish', topic: 'kept', payload: empty, retain: true }));
  await second.writer.close(false);
  assert.deepEqual(await retained(), []);
});

await test('the Will is published unless the client sent DISCONNECT with reason 0x00', async () => {
  const { broker, connect, retained } = harness();
  const normal = await connect(true);
  await normal.writer.write(encodePacket({ cmd: 'disconnect', reasonCode: 0 }));
  await normal.writer.close(false);
  assert.deepEqual(await retained(), []);

  const withWill = await connect(true);
  await withWill.writer.write(encodePacket({ cmd: 'disconnect', reasonCode: 4 }));
  await withWill.writer.close(false);
  assert.deepEqual(await retained(), ['status offline retain=true']);

  const second = await connect();
  await second.writer.write(encodePacket({ cmd: 'publish', topic: 'status', payload: empty, retain: true }));
  await second.writer.close(false);
  await connect(true);
  assert.equal(broker.drop(), true);
  assert.equal(broker.drop(), false);
  assert.deepEqual(await retained(), ['status offline retain=true']);
});

await test('a blank Client Identifier receives an Assigned Client Identifier in CONNACK', async () => {
  const broker = scriptedBroker();
  const decoder = new PacketDecoder();
  /** @type {import('durable-mqtt/codec').WirePacket[]} */
  const received = [];
  const writer = await broker.transport.open(
    {
      bytes(chunk) {
        received.push(...decoder.push(chunk));
      },
      end() {},
      fail() {},
    },
    context,
  );
  await writer.write(encodePacket({ cmd: 'connect', clientId: '' }));
  await macrotask();
  await writer.close(false);
  let connack;
  for (const packet of received) if (packet.cmd === 'connack') connack = packet;
  assert.ok(connack !== undefined);
  assert.equal(connack.reasonCode, 0);
  assert.equal(connack.assignedClientIdentifier, 'scripted-client');
});

await test('a closed scripted writer rejects further packets and drops queued deliveries', async () => {
  const { writer, received } = await harness().connect();
  const ping = encodePacket({ cmd: 'pingreq' });
  const pending = writer.write(ping);
  await writer.close(true);
  await pending;
  assert.equal(received.length, 1, 'only CONNACK reached the client');
  await assert.rejects(writer.write(ping), /closed/u);
});

await test('the scripted broker refuses unsupported methods and closes on unsolicited AUTH', async () => {
  const { connect } = harness();
  const refused = await connect(false, 10, true);
  assert.deepEqual(refused.received, [{ cmd: 'connack', sessionPresent: false, reasonCode: 0x8c }]);
  await assert.rejects(refused.writer.write(encodePacket({ cmd: 'pingreq' })), /closed/u);
  const { writer, received } = await connect();
  await writer.write(encodePacket({ cmd: 'auth', reasonCode: 0x19, authenticationMethod: 'example' }));
  assert.deepEqual(received.at(-1), { cmd: 'disconnect', reasonCode: 0x82 });
  await assert.rejects(writer.write(encodePacket({ cmd: 'pingreq' })), /closed/u);
});
