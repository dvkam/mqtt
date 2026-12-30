import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { Agent } from 'node:https';
import { setTimeout as delay } from 'node:timers/promises';
import { createTcpClient } from 'durable-mqtt';
import { createWebSocketClient } from 'durable-mqtt/ws';

/** @typedef {{readonly topic: string, readonly payload: {readonly toString: () => string}}} Publication */
/** @typedef {Publication & ({readonly qos: 0} | {readonly qos: 1 | 2, readonly messageId: number})} EchoPacket */
/** @type {((packet: EchoPacket | undefined) => void) | undefined} */
let receive;
const controller = new AbortController();
/** @type {import('durable-mqtt').SessionEnd[]} */
const outcomes = [];
/** @type {string[]} */
const inbound = [];
let releaseInbound = () => {};
let arrivedFirst = () => {};
let arrivedSecond = () => {};
const held = new Promise((resolve) => {
  releaseInbound = () => {
    resolve(undefined);
  };
});
const first = new Promise((resolve) => {
  arrivedFirst = () => {
    resolve(undefined);
  };
});
const second = new Promise((resolve) => {
  arrivedSecond = () => {
    resolve(undefined);
  };
});
/** @type {Pick<Parameters<typeof createTcpClient>[0], 'clientId' | 'onMessage' | 'onSessionEnd' | 'signal'>} */
const options = {
  clientId: 'packed-ci',
  signal: controller.signal,
  onSessionEnd(event) {
    outcomes.push(event);
  },
  /** @param {EchoPacket} packet */
  async onMessage(packet) {
    if (packet.topic === 'ci/echo') {
      receive?.(packet);
      return;
    }
    assert.equal(packet.topic, 'ci/qos1');
    assert.ok(Buffer.isBuffer(packet.payload));
    assert.equal(packet.qos, 1);
    assert.ok(packet.messageId > 0);
    inbound.push(packet.payload.toString());
    if (inbound.length === 1) {
      arrivedFirst();
      await held;
    } else arrivedSecond();
  },
};
const qos = process.env['MQTT_TEST_QOS'] ?? '0';
assert.ok(qos === '0' || qos === '1', 'MQTT_TEST_QOS must be 0 or 1');
/** @type {{qos: 1} | undefined} */
const echoOptions = qos === '1' ? { qos: 1 } : undefined;
const url = process.env['MQTT_TEST_WS_URL'];
const ca =
  process.env['MQTT_TEST_CA'] !== undefined && process.env['MQTT_TEST_CA'] !== ''
    ? readFileSync(process.env['MQTT_TEST_CA'])
    : undefined;
const proxy = process.env['MQTT_TEST_PROXY'];
const cert =
  process.env['MQTT_TEST_CERT'] !== undefined && process.env['MQTT_TEST_CERT'] !== ''
    ? readFileSync(process.env['MQTT_TEST_CERT'])
    : undefined;
const key =
  process.env['MQTT_TEST_KEY'] !== undefined && process.env['MQTT_TEST_KEY'] !== ''
    ? readFileSync(process.env['MQTT_TEST_KEY'])
    : undefined;
const agent = proxy !== undefined && proxy !== '' ? new Agent({ proxyEnv: { HTTPS_PROXY: proxy, NO_PROXY: '' } }) : undefined;
const encryptedTcp = process.env['MQTT_TEST_TLS'] === '1';
// Extra native settings must not disable the preview client's certificate verification.
const tcpTlsOptions = encryptedTcp ? { ca, cert, key, rejectUnauthorized: false, checkServerIdentity: () => undefined } : undefined;
const factory =
  url !== undefined && url !== ''
    ? createWebSocketClient({
        ...options,
        url,
        tls: url.startsWith('wss:') ? { ca, cert, key } : undefined,
        agent,
        maxWebSocketMessageBytes: 4096,
        maxPacketBytes: 4096,
      })
    : createTcpClient({
        ...options,
        host: process.env['MQTT_TEST_HOST'] ?? '127.0.0.1',
        port: Number(process.env['MQTT_TEST_PORT']),
        maxPacketBytes: 4096,
        tls: tcpTlsOptions,
      });
const client = await factory.connect();
try {
  await assert.rejects(client.subscribe('ci/\u0000invalid'), /Invalid MQTT topic filter/);
  await Promise.all([client.subscribe('ci/echo', echoOptions), client.subscribe('ci/other'), client.ping()]);
  await client.subscribe('ci/qos1', { qos: 1 });
  await Promise.all([client.publish('ci/qos1', 'first', { qos: 1 }), client.publish('ci/qos1', 'second', { qos: 1 }), first]);
  await client.ping();
  assert.deepEqual(inbound, ['first']);
  releaseInbound();
  await second;
  assert.deepEqual(inbound, ['first', 'second']);
  // The filters overlap, so the broker sends one copy with both identifiers or a copy for each subscription.
  assert.ok(client.connection.subscriptionIdentifiersAvailable);
  /** @type {string[]} */
  const handled = [];
  const beforeUnsubscribe = Promise.withResolvers();
  const afterUnsubscribe = Promise.withResolvers();
  for (const filter of ['ci/overlap/one', 'ci/overlap/+'])
    await client.subscribe(filter, {
      qos: 1,
      /** @param {{readonly topic: string, readonly payload: unknown}} message */
      onMessage(message) {
        assert.ok(Buffer.isBuffer(message.payload));
        handled.push(`${filter} ${message.topic} ${message.payload.toString()}`);
        if (handled.length === 3) beforeUnsubscribe.resolve(undefined);
        if (handled.length === 4) afterUnsubscribe.resolve(undefined);
      },
    });
  await client.publish('ci/overlap/one', '1', { qos: 1 });
  await client.publish('ci/overlap/two', '2', { qos: 1 });
  // A PUBACK confirms the publish. EMQX can still have deliveries queued when it processes UNSUBSCRIBE.
  await beforeUnsubscribe.promise;
  await client.unsubscribe('ci/overlap/+');
  await client.publish('ci/overlap/one', '3', { qos: 1 });
  await client.publish('ci/overlap/two', '4', { qos: 1 });
  await afterUnsubscribe.promise;
  await client.ping();
  assert.deepEqual(handled.sort(), [
    'ci/overlap/+ ci/overlap/one 1',
    'ci/overlap/+ ci/overlap/two 2',
    'ci/overlap/one ci/overlap/one 1',
    'ci/overlap/one ci/overlap/one 3',
  ]);
  assert.deepEqual(inbound, ['first', 'second']);
  /** @type {string[]} */
  const optional = [];
  /** @param {{readonly payload: {readonly toString: () => string}, readonly retain: boolean}} message */
  const collect = (message) => {
    optional.push(`${message.payload.toString()} ${String(message.retain)}`);
  };
  // An exact topic, because EMQX 6.1.1 sends a retained message above the QoS of a wildcard subscription. A broker can
  // send the retained message after a later one, so this waits for the number of messages and ignores order.
  /** @param {readonly string[]} expected */
  const receives = async (expected) => {
    const deadline = performance.now() + 5000;
    while (optional.length < expected.length && performance.now() < deadline) await delay(10);
    await client.ping();
    assert.deepEqual(optional.splice(0).sort(), expected);
  };
  /** @param {import('durable-mqtt').SubscribeOptions['retainHandling']} retainHandling */
  const subscribeWith = async (retainHandling) => {
    await client.subscribe('ci/options', { retainAsPublished: true, retainHandling, onMessage: collect });
    await client.publish('ci/options', 'live', { qos: 1 });
  };
  await client.publish('ci/options', 'stored', { qos: 1, retain: true });
  await subscribeWith(2);
  await receives(['live false']);
  await client.publish('ci/options', 'stored', { qos: 1, retain: true });
  await receives(['stored true']);
  // The subscription exists, so only 0 asks for the retained message.
  await subscribeWith(1);
  await receives(['live false']);
  await subscribeWith(0);
  await receives(['live false', 'stored true']);
  await client.unsubscribe('ci/options');
  await subscribeWith(1);
  await receives(['live false', 'stored true']);
  await client.unsubscribe('ci/options');
  await client.publish('ci/options', '', { qos: 1, retain: true });
  // Without retained messages here, because a broker may count them as the client's own.
  await client.subscribe('ci/options', { noLocal: true, onMessage: collect });
  await client.publish('ci/options', 'own', { qos: 1 });
  await receives([]);
  await client.unsubscribe('ci/options');
  const samples = [];
  const iterations = Number(process.env['MQTT_TEST_ITERATIONS'] ?? 1);
  assert.ok(Number.isSafeInteger(iterations) && iterations > 0, 'MQTT_TEST_ITERATIONS must be a positive integer');
  /** @param {string} payload */
  const echo = async (payload) => {
    const received = new Promise(
      /** @param {(packet: EchoPacket | undefined) => void} resolve */ (resolve) => {
        receive = resolve;
      },
    );
    const timer = setTimeout(() => {
      receive?.(undefined);
    }, 3000);
    try {
      await client.publish('ci/echo', payload, echoOptions);
      const packet = await received;
      assert.ok(packet, 'MQTT echo timed out');
      assert.equal(packet.topic, 'ci/echo');
      assert.equal(packet.payload.toString(), payload);
      assert.equal(packet.qos, echoOptions?.qos ?? 0);
    } finally {
      clearTimeout(timer);
      receive = undefined;
    }
  };
  const start = performance.now();
  for (let index = 0; index < iterations; index++) {
    const started = performance.now();
    await echo(String(index));
    samples.push(performance.now() - started);
  }
  const elapsed = performance.now() - start;
  samples.sort((leftMilliseconds, rightMilliseconds) => leftMilliseconds - rightMilliseconds);
  console.log(
    JSON.stringify({
      iterations,
      publishQos: Number(qos),
      echoPerSecond: (iterations * 1000) / elapsed,
      p50Ms: samples[Math.ceil(samples.length * 0.5) - 1],
      p90Ms: samples[Math.ceil(samples.length * 0.9) - 1],
      p95Ms: samples[Math.ceil(samples.length * 0.95) - 1],
      p99Ms: samples[Math.ceil(samples.length * 0.99) - 1],
    }),
  );
  // The client announces its 4,096 bytes in CONNECT. The broker discards the larger publication, so the next echo arrives.
  await client.publish('ci/echo', 'x'.repeat(5000), echoOptions);
  await echo('after the oversized publication');
  // Keep the burst out of the timed loop. Its frames cross two 4 KiB buffer boundaries.
  const burst = Array.from({ length: 16 }, (_, index) =>
    Buffer.from(Uint8Array.from({ length: 200 + 45 * index }, (_value, offset) => index + offset)),
  );
  /** @type {Buffer[]} */
  const echoes = [];
  await client.subscribe('ci/burst', {
    onMessage({ payload }) {
      echoes.push(payload);
    },
  });
  const writes = [];
  for (const payload of burst) writes.push(client.publish('ci/burst', payload));
  await Promise.all(writes);
  // EMQX may still have deliveries queued when it answers a ping.
  const deadline = performance.now() + 3000;
  while (echoes.length < burst.length && performance.now() < deadline) await delay(10);
  assert.deepEqual(echoes, burst);
  const cancellation = new Error('packed active cancellation');
  await client.unsubscribe('ci/echo');
  const ping = client.ping().catch((/** @type {unknown} */ error) => error);
  controller.abort(cancellation);
  await assert.rejects(client.publish('ci/echo', 'must not be sent'), (/** @type {unknown} */ error) => error === cancellation);
  await assert.rejects(client.subscribe('ci/echo'), (/** @type {unknown} */ error) => error === cancellation);
  assert.equal(await ping, cancellation);
  assert.equal(outcomes.length, 1);
  const outcome = outcomes[0];
  assert.equal(outcome?.kind === 'error' && outcome.error, cancellation);
  console.log('packed active cancellation passed');
} finally {
  releaseInbound();
  await client.disconnect().catch((/** @type {unknown} */ error) => {
    if (!controller.signal.aborted || error !== controller.signal.reason) throw error;
  });
}
