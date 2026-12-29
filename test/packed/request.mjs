import assert from 'node:assert/strict';
import { setImmediate } from 'node:timers/promises';
import { createReconnectingClient, createTcpClient } from 'durable-mqtt';
import { createRequester, respond } from 'durable-mqtt/request';

const host = '127.0.0.1';
const port = Number(process.env['MQTT_TEST_PORT'] ?? 1883);
const base = `ci/request/${process.pid}`;
const count = 200;

/** @type {unknown[]} */
const replyErrors = [];
let running = 0;
/** @type {import('durable-mqtt').ReconnectingClient<Buffer>} */
const responder = createReconnectingClient(
  createTcpClient,
  { host, port, clientId: `ci-responder-${process.pid}` },
  {
    subscriptions: [
      {
        topic: `${base}/square/+`,
        qos: 2,
        onMessage: respond(
          () => responder,
          async ({ topic, payload }) => {
            running++;
            const value = Number(payload.toString());
            if (value % 7 === 0) await setImmediate();
            return value < 0 ? undefined : { payload: String(value * value), userProperties: [['from', topic]] };
          },
          {
            qos: 1,
            allow: (topic) => topic.startsWith(`${base}/replies/`),
            onReplyError: (error) => {
              replyErrors.push(error);
            },
          },
        ),
      },
    ],
  },
);
await responder.session();

const client = createReconnectingClient(createTcpClient, { host, port, clientId: `ci-requester-${process.pid}` });
const { request } = createRequester(client, { replyTopic: `${base}/replies/a`, maxPending: count });

// Requests at every QoS overlap, and each answer has to find its own request.
await Promise.all(
  Array.from({ length: count }, async (_, value) => {
    const topic = `${base}/square/${value}`;
    const reply = await request(topic, String(value), { qos: value % 3 === 0 ? 0 : value % 3 === 1 ? 1 : 2 });
    assert.equal(reply.payload.toString(), String(value * value));
    assert.deepEqual(reply.userProperties, [['from', topic]]);
  }),
);
assert.equal(running, count);

// Mosquitto reports that nobody subscribes to a topic, so the request does not wait for its deadline.
const before = performance.now();
await assert.rejects(request(`${base}/nobody`, 'x', { timeoutMs: 5000 }), {
  code: 'ERR_MQTT_NO_RESPONSE',
  reasonCode: 0x10,
  fatal: false,
});
assert.ok(performance.now() - before < 2500);

// The responder decides not to answer, and the deadline ends the request.
await assert.rejects(request(`${base}/square/none`, '-1', { timeoutMs: 100 }), { code: 'ERR_MQTT_NO_RESPONSE' });
assert.equal(running, count + 1);

// A QoS 1 handler of the same connection waits for an answer.
const session = await client.session();
const inside = Promise.withResolvers();
await session.subscribe(`${base}/job`, {
  qos: 1,
  onMessage: async () => {
    inside.resolve((await request(`${base}/square/12`, '12')).payload.toString());
  },
});
await session.publish(`${base}/job`, 'go', { qos: 1 });
assert.equal(await inside.promise, '144');

assert.deepEqual(replyErrors, []);
await Promise.all([client.disconnect(), responder.disconnect()]);
console.log(`Packed requests got ${count} matching answers through Mosquitto, a report about a missing subscriber and a deadline`);
