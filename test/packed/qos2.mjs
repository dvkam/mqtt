import assert from 'node:assert/strict';
import { once } from 'node:events';
import { connect, createServer } from 'node:net';
import { createReconnectingClient, createSessionState, createTcpClient } from 'mqtt';

const host = '127.0.0.1';
const brokerPort = Number(process.env['MQTT_TEST_PORT'] ?? 1883);
const topic = `ci/qos2/${process.pid}`;
const PUBREC = 5;
const PUBREL = 6;
const PUBCOMP = 7;
const packetNames = new Map([
  [3, 'PUBLISH'],
  [PUBREC, 'PUBREC'],
  [PUBREL, 'PUBREL'],
  [PUBCOMP, 'PUBCOMP'],
]);

/** @param {() => boolean} condition */
async function waitFor(condition) {
  const deadline = performance.now() + 5000;
  while (!condition()) {
    if (performance.now() > deadline) throw new Error('Timed out');
    await new Promise((resolve) => {
      setTimeout(resolve, 10);
    });
  }
}

// A TCP proxy in front of the broker. `cut` names one packet type and its sender. When that packet arrives, the proxy
// drops it and closes the connection, so the check decides which packet of an exchange is lost.
/** @type {{ from: 'client' | 'broker', type: number } | undefined} */
let cut;
// Each PUBLISH, PUBREC, PUBREL and PUBCOMP that the proxy forwarded, as `sender NAME`. A PUBLISH with the DUP flag adds
// ` dup`, and an acknowledgment with a reason code other than 0 adds the code.
/** @type {string[]} */
const forwarded = [];
let compactClientPublishes = 0;
// Closes the connection that the proxy accepted last.
let closeConnection = () => {};
// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Developer experience: createServer in node:net hands its connection listener a native net.Socket, and the proxy calls its write and destroy methods. No readonly type of a socket satisfies the rule, so removing this would mean a wrapper object around each socket that hides what the proxy does.
const proxy = createServer((client) => {
  const upstream = connect(brokerPort, host);
  const close = () => {
    client.destroy();
    upstream.destroy();
  };
  closeConnection = close;
  /**
   * Forward each complete MQTT packet that one side sent to the other side.
   * @param {'client' | 'broker'} from
   */
  const relay = (from) => {
    const to = from === 'client' ? upstream : client;
    let pending = Buffer.alloc(0);
    /** @param {Readonly<Uint8Array<Readonly<ArrayBufferLike>>>} chunk */
    return (chunk) => {
      pending = Buffer.concat([pending, chunk]);
      for (;;) {
        let length = 0;
        let index = 1;
        for (let multiplier = 1; ; multiplier *= 128) {
          const digit = pending[index++];
          if (digit === undefined) return;
          length += (digit & 127) * multiplier;
          if ((digit & 128) === 0) break;
        }
        if (pending.length < index + length) return;
        if (cut?.from === from && cut.type === (pending[0] ?? 0) >> 4) {
          cut = undefined;
          close();
          return;
        }
        const header = pending[0] ?? 0;
        const name = packetNames.get(header >> 4);
        if (name === 'PUBLISH') {
          forwarded.push(`${from} PUBLISH${(header & 8) === 0 ? '' : ' dup'}`);
          if (from === 'client' && pending.readUInt16BE(index) === 0) compactClientPublishes++;
        } else if (name !== undefined) forwarded.push(`${from} ${name}${length > 2 ? ` 0x${(pending[4] ?? 0).toString(16)}` : ''}`);
        to.write(pending.subarray(0, index + length));
        pending = pending.subarray(index + length);
      }
    };
  };
  client.on('data', relay('client')).on('error', close).on('close', close);
  upstream.on('data', relay('broker')).on('error', close).on('close', close);
});
proxy.listen(0, host);
await once(proxy, 'listening');
const address = proxy.address();
assert.ok(address !== null && typeof address !== 'string');

/** @type {string[]} */
const peerReceived = [];
/** @type {{ readonly payload: string, readonly dup: boolean }[]} */
const clientReceived = [];
/** @type {import('mqtt').ReconnectEvent[]} */
const events = [];

/** @param {Readonly<{ payload: Readonly<{ toString(): string }> }>} message */
const onPeerMessage = (message) => {
  peerReceived.push(message.payload.toString());
};
// The handler calls for the payload 'held' stay pending until the check settles them.
/** @type {{ readonly resolve: () => void, readonly reject: (reason: Readonly<Error>) => void }[]} */
const held = [];
/** @param {Readonly<{ payload: Readonly<{ toString(): string }>, dup: boolean }>} message */
const onClientMessage = async (message) => {
  const payload = message.payload.toString();
  clientReceived.push({ payload, dup: message.dup });
  if (payload !== 'held') return;
  await new Promise((resolve, reject) => {
    held.push({
      resolve: () => {
        resolve(undefined);
      },
      reject,
    });
  });
};
const unexpectedQosOne = () => {
  throw new Error('The broker delivered a QoS 2 publication at QoS 1');
};

const peer = await createTcpClient({
  host,
  port: brokerPort,
  clientId: `packed-qos2-peer-${process.pid}`,
  onQosOneMessage: unexpectedQosOne,
  onQosTwoMessage: onPeerMessage,
}).connect();
const client = createReconnectingClient(
  createTcpClient,
  {
    host,
    port: address.port,
    clientId: `packed-qos2-${process.pid}`,
    sessionExpiryInterval: 60,
    outboundTopicAliasMaximum: 1,
    // The broker then finishes one inbound exchange before the next, so the proxy sees them in a fixed order.
    receiveMaximum: 1,
    onQosOneMessage: unexpectedQosOne,
    onQosTwoMessage: onClientMessage,
  },
  {
    resume: true,
    subscriptions: [{ topic: `${topic}/in/#`, qos: 2 }],
    // The check loses six connections in a row, so the delay must not grow with each one.
    initialDelayMs: 200,
    maxDelayMs: 200,
    onReconnect(event) {
      events.push(event);
    },
  },
);

/**
 * The session of the nth `connected` event, counted from 1.
 * @param {number} generation
 */
async function sessionOf(generation) {
  await waitFor(() => events.some((event) => event.kind === 'connected' && event.generation === generation));
  return client.session();
}

/**
 * The publications the nth `connected` event lists in `resent`, without their Packet Identifiers.
 * @param {number} generation
 */
function resent(generation) {
  const event = events.find((candidate) => candidate.kind === 'connected' && candidate.generation === generation);
  assert.ok(event?.kind === 'connected');
  return (event.resent ?? []).map(({ topic: name, qos, acknowledged }) => ({ topic: name, qos, acknowledged }));
}

/**
 * The `pubrec` and `pubcomp` events for a topic, as `kind reasonCode`.
 * @param {string} name
 */
function acknowledgments(name) {
  /** @type {string[]} */
  const list = [];
  for (const event of events)
    if ((event.kind === 'pubrec' || event.kind === 'pubcomp') && event.topic === name)
      list.push(`${event.kind} ${event.reasonCode}`);
  return list;
}

/**
 * Wait until the proxy forwarded as many exchange packets as `expected` lists, and take them from the log.
 * @param {readonly string[]} expected
 */
async function exchanged(expected) {
  await waitFor(() => forwarded.length >= expected.length);
  assert.deepEqual(forwarded.splice(0), expected);
}

try {
  assert.deepEqual(await peer.subscribe(`${topic}/out/#`, { qos: 2 }), { grantedQos: 2, reasonCode: 2 });
  const first = await sessionOf(1);
  assert.equal(first.connection.maximumQos, 2);
  assert.ok(first.connection.topicAliasMaximum > 0);
  const [connected] = events;
  assert.ok(connected?.kind === 'connected');
  assert.deepEqual(connected.subscriptions, [{ topic: `${topic}/in/#`, qos: 2, result: { grantedQos: 2, reasonCode: 2 } }]);

  // Both directions on one connection. Each publish promise resolves on PUBCOMP.
  /** @type {string[]} */
  const batch = [];
  for (let index = 0; index < 10; index++) batch.push(`round trip ${index}`);
  const [binding, ...rest] = batch;
  assert.notEqual(binding, undefined);
  if (binding === undefined) throw new Error('Expected a binding payload');
  await first.publish(`${topic}/out/batch`, binding, { qos: 2 });
  await Promise.all(rest.map(async (payload) => first.publish(`${topic}/out/batch`, payload, { qos: 2 })));
  await Promise.all(batch.map(async (payload) => peer.publish(`${topic}/in/batch`, payload, { qos: 2 })));
  await waitFor(() => peerReceived.length >= batch.length && clientReceived.length >= batch.length);
  assert.deepEqual(peerReceived, batch);
  assert.ok(compactClientPublishes > 0, 'Mosquitto received alias-only QoS 2 PUBLISH packets');
  assert.deepEqual(
    clientReceived,
    batch.map((payload) => ({ payload, dup: false })),
  );

  // Each exchange takes four packets, and the batch ran in both directions.
  await waitFor(() => forwarded.length === 8 * batch.length);
  forwarded.length = 0;

  // The connection ends before the client reads PUBREC. The resumed session sends the PUBLISH again with DUP.
  cut = { from: 'broker', type: PUBREC };
  await assert.rejects(first.publish(`${topic}/out/a`, 'PUBREC lost', { qos: 2 }));
  const second = await sessionOf(2);
  assert.equal(second.connection.sessionPresent, true);
  assert.deepEqual(resent(2), [{ topic: `${topic}/out/a`, qos: 2, acknowledged: false }]);
  await exchanged(['client PUBLISH', 'client PUBLISH dup', 'broker PUBREC', 'client PUBREL', 'broker PUBCOMP']);
  await waitFor(() => acknowledgments(`${topic}/out/a`).length === 2);
  assert.deepEqual(acknowledgments(`${topic}/out/a`), ['pubrec 0', 'pubcomp 0']);

  // The connection ends before the broker reads PUBREL. The resumed session sends only the PUBREL again.
  cut = { from: 'client', type: PUBREL };
  await assert.rejects(second.publish(`${topic}/out/b`, 'PUBREL lost', { qos: 2 }));
  const third = await sessionOf(3);
  assert.equal(third.connection.sessionPresent, true);
  assert.deepEqual(resent(3), [{ topic: `${topic}/out/b`, qos: 2, acknowledged: true }]);
  await exchanged(['client PUBLISH', 'broker PUBREC', 'client PUBREL', 'broker PUBCOMP']);
  await waitFor(() => acknowledgments(`${topic}/out/b`).length === 1);
  assert.deepEqual(acknowledgments(`${topic}/out/b`), ['pubcomp 0']);

  // The connection ends before the client reads PUBCOMP, so the broker has released the message. The resumed session
  // sends only the PUBREL again, and the subscriber gets no second copy.
  cut = { from: 'broker', type: PUBCOMP };
  await assert.rejects(third.publish(`${topic}/out/c`, 'PUBCOMP lost', { qos: 2 }));
  const fourth = await sessionOf(4);
  assert.equal(fourth.connection.sessionPresent, true);
  assert.deepEqual(resent(4), [{ topic: `${topic}/out/c`, qos: 2, acknowledged: true }]);
  await exchanged(['client PUBLISH', 'broker PUBREC', 'client PUBREL', 'client PUBREL', 'broker PUBCOMP']);
  await waitFor(() => acknowledgments(`${topic}/out/c`).length === 1);
  assert.deepEqual(acknowledgments(`${topic}/out/c`), ['pubcomp 0']);

  // With Receive Maximum 1 the broker sends an inbound publication only after the PUBCOMP of the one before it, so each
  // loss below is followed by a publication that arrives only when the client finished the exchange.
  const inboundExchange = ['broker PUBLISH', 'client PUBREC', 'broker PUBREL', 'client PUBCOMP'];

  // The connection ends before the broker reads the client's PUBREC, so the broker sends its PUBLISH again. The handler
  // already has the message and does not run a second time.
  cut = { from: 'client', type: PUBREC };
  await peer.publish(`${topic}/in/d`, 'inbound PUBREC lost', { qos: 2 });
  const fifth = await sessionOf(5);
  assert.equal(fifth.connection.sessionPresent, true);
  await peer.publish(`${topic}/in/e`, 'after the lost PUBREC', { qos: 2 });
  await exchanged(['broker PUBLISH', 'broker PUBLISH dup', 'client PUBREC', 'broker PUBREL', 'client PUBCOMP', ...inboundExchange]);

  // The connection ends before the client reads the broker's PUBREL. The broker sends the PUBREL again, and the client
  // answers it with PUBCOMP.
  cut = { from: 'broker', type: PUBREL };
  await peer.publish(`${topic}/in/f`, 'inbound PUBREL lost', { qos: 2 });
  const sixth = await sessionOf(6);
  assert.equal(sixth.connection.sessionPresent, true);
  await peer.publish(`${topic}/in/g`, 'after the lost PUBREL', { qos: 2 });
  await exchanged(['broker PUBLISH', 'client PUBREC', 'broker PUBREL', 'client PUBCOMP', ...inboundExchange]);

  // The connection ends before the broker reads the client's PUBCOMP. The client has freed the Packet Identifier, so it
  // answers the PUBREL that the broker sends again with reason 0x92, and the broker goes on.
  cut = { from: 'client', type: PUBCOMP };
  await peer.publish(`${topic}/in/h`, 'client PUBCOMP lost', { qos: 2 });
  const seventh = await sessionOf(7);
  assert.equal(seventh.connection.sessionPresent, true);
  await peer.publish(`${topic}/in/i`, 'after the lost PUBCOMP', { qos: 2 });
  await exchanged(['broker PUBLISH', 'client PUBREC', 'broker PUBREL', 'broker PUBREL', 'client PUBCOMP 0x92', ...inboundExchange]);

  // The connection ends while the handler still runs, so the broker sends its PUBLISH again. The resumed session holds
  // the PUBREC while that handler runs. The handler then fails, and the session calls it again with the duplicate.
  await peer.publish(`${topic}/in/k`, 'held', { qos: 2 });
  await waitFor(() => held.length === 1);
  closeConnection();
  const eighth = await sessionOf(8);
  assert.equal(eighth.connection.sessionPresent, true);
  await exchanged(['broker PUBLISH', 'broker PUBLISH dup']);
  await new Promise((resolve) => {
    setTimeout(resolve, 200);
  });
  assert.deepEqual(forwarded, []);
  held.shift()?.reject(new Error('The first handler call failed'));
  await waitFor(() => held.length === 1);
  assert.deepEqual(forwarded, []);
  held.shift()?.resolve();
  await peer.publish(`${topic}/in/l`, 'after the held PUBREC', { qos: 2 });
  await exchanged(['client PUBREC', 'broker PUBREL', 'client PUBCOMP', ...inboundExchange]);

  await eighth.publish(`${topic}/out/j`, 'last', { qos: 2 });
  await waitFor(() => peerReceived.includes('last'));

  assert.deepEqual(peerReceived.slice(batch.length), ['PUBREC lost', 'PUBREL lost', 'PUBCOMP lost', 'last']);
  // The handler saw each message once and never a duplicate, because the broker's second PUBLISH got PUBREC without a
  // delivery.
  assert.deepEqual(clientReceived.slice(batch.length), [
    ...[
      'inbound PUBREC lost',
      'after the lost PUBREC',
      'inbound PUBREL lost',
      'after the lost PUBREL',
      'client PUBCOMP lost',
      'after the lost PUBCOMP',
      'held',
    ].map((payload) => ({ payload, dup: false })),
    // Only the call that followed the failed handler saw the duplicate.
    { payload: 'held', dup: true },
    { payload: 'after the held PUBREC', dup: false },
  ]);

  // A broker session that another process left behind holds a QoS 2 subscription. A new session state holds no
  // session, so the client closes the connection when the broker resumes one (MQTT-3.2.2-4). A client that adopts the
  // session needs both handlers, because no packet tells it at which QoS the broker delivers. The message that the
  // broker queued in between then reaches its handler.
  const leftBehind = { host, port: brokerPort, clientId: `packed-qos2-left-${process.pid}`, sessionExpiryInterval: 60 };
  const owner = await createTcpClient({ ...leftBehind, onQosOneMessage() {}, onQosTwoMessage() {} }).connect();
  assert.deepEqual(await owner.subscribe(`${topic}/left/#`, { qos: 2 }), { grantedQos: 2, reasonCode: 2 });
  await owner.disconnect();
  await assert.rejects(createTcpClient({ ...leftBehind, cleanStart: false, sessionState: createSessionState() }).connect(), {
    code: 'ERR_MQTT_SESSION_MISSING',
  });
  const adopting = { ...leftBehind, cleanStart: false, sessionState: createSessionState(), adoptBrokerSession: true };
  await assert.rejects(createTcpClient({ ...adopting, onQosOneMessage() {} }).connect(), { code: 'ERR_MQTT_INVALID_ARGUMENT' });
  await peer.publish(`${topic}/left/a`, 'queued for the next process', { qos: 2 });
  /** @type {string[]} */
  const adopted = [];
  /** @param {Readonly<{ payload: Readonly<{ toString(): string }> }>} message */
  const onAdopted = (message) => {
    adopted.push(message.payload.toString());
  };
  const successor = await createTcpClient({
    ...adopting,
    onQosOneMessage() {},
    onQosTwoMessage: onAdopted,
  }).connect();
  assert.equal(successor.connection.sessionPresent, true);
  await waitFor(() => adopted.length === 1);
  assert.deepEqual(adopted, ['queued for the next process']);
  await successor.disconnect();
  // A session state that saw the SUBACK knows the subscription, so a client without the handlers fails before it opens
  // a connection.
  const known = createSessionState();
  const subscriber = await createTcpClient({
    ...leftBehind,
    sessionState: known,
    onQosOneMessage() {},
    onQosTwoMessage() {},
  }).connect();
  await subscriber.subscribe(`${topic}/left/#`, { qos: 2 });
  await subscriber.disconnect();
  await assert.rejects(createTcpClient({ ...leftBehind, cleanStart: false, sessionState: known }).connect(), {
    code: 'ERR_MQTT_INVALID_ARGUMENT',
  });
} finally {
  await client.disconnect().catch(() => {});
  await peer.disconnect();
  proxy.close();
}

console.log(
  'Packed TCP clients exchanged QoS 2 publications through Mosquitto, each delivered once, with each of PUBREC, PUBREL and PUBCOMP lost once in either direction, a PUBREC held for a handler of an earlier connection, and a queued message delivered to a client that adopted the session',
);
