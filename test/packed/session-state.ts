import assert from 'node:assert/strict';
import { createSessionState, createTcpClient } from 'mqtt';
import { createWebSocketClient } from 'mqtt/ws';

const url = process.env['MQTT_TEST_WS_URL'];
const port = Number(process.env['MQTT_TEST_PORT']);
const topic = 'ci/queued/' + String(process.pid);
const sessionState = createSessionState();

async function connect(role: 'first' | 'publisher' | 'resumed') {
  const options =
    role === 'publisher'
      ? { clientId: 'packed-publisher' }
      : {
          clientId: 'packed-subscriber',
          cleanStart: role === 'first',
          sessionState,
          sessionExpiryInterval: 60,
          onQosOneMessage() {
            assert.fail('The broker lowered the delivery QoS to 1');
          },
          onQosTwoMessage() {
            assert.fail('The publication missed the subscription handler');
          },
        };
  return url === undefined
    ? createTcpClient({ ...options, host: '127.0.0.1', port }).connect()
    : createWebSocketClient({ ...options, url }).connect();
}

let delivery = Promise.withResolvers<boolean>();
const deliveries: boolean[] = [];
function onMessage(message: { readonly topic: string; readonly qos: number; readonly retain: boolean; readonly payload: unknown }) {
  assert.equal(message.topic, topic);
  assert.equal(message.qos, 2);
  assert.ok(Buffer.isBuffer(message.payload));
  assert.equal(message.payload.toString(), message.retain ? 'kept' : 'while away');
  deliveries.push(message.retain);
  delivery.resolve(message.retain);
}

const first = await connect('first');
try {
  assert.equal(first.connection.sessionPresent, false);
  assert.equal((await first.subscribe(topic, { qos: 2, onMessage })).grantedQos, 2);
} finally {
  await first.disconnect();
}

const publisher = await connect('publisher');
try {
  await publisher.publish(topic, 'while away', { qos: 2 });
  const resumed = await connect('resumed');
  try {
    assert.equal(resumed.connection.sessionPresent, true);
    assert.equal(await delivery.promise, false);
    await resumed.unsubscribe(topic);
    await publisher.publish(topic, 'kept', { qos: 2, retain: true });
    delivery = Promise.withResolvers<boolean>();
    await resumed.subscribe(topic, { qos: 2, onMessage });
    assert.equal(await delivery.promise, true);
    await resumed.unsubscribe(topic);
    assert.deepEqual(deliveries, [false, true]);
  } finally {
    await resumed.disconnect();
  }
} finally {
  await publisher.publish(topic, new Uint8Array(0), { qos: 1, retain: true });
  await publisher.disconnect();
}
console.log('The resumed session received the queued QoS 2 publication and the new subscription received the retained copy.');
