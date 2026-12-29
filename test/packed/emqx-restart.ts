import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { text } from 'node:stream/consumers';
import { createReconnectingClient, createTcpClient, type ReconnectEvent } from 'durable-mqtt';

const [launcher, broker] = process.argv.slice(2);
assert.ok(launcher !== undefined && broker !== undefined);
let port = Number(process.env['MQTT_TEST_PORT']);
const topic = 'ci/restart';
const events: ReconnectEvent[] = [];
const waiting = Promise.withResolvers<void>();
let received = Promise.withResolvers<string>();
const connection = {
  host: '127.0.0.1',
  clientId: 'packed-restart',
  cleanStart: true,
  onMessage(message: { readonly payload: { readonly toString: () => string } }) {
    received.resolve(message.payload.toString());
  },
};
const client = createReconnectingClient(
  (options: Readonly<typeof connection>) => createTcpClient({ ...options, port }),
  connection,
  {
    subscriptions: [{ topic }],
    // Docker can assign another port on restart. Wait for the new mapping before the first retry.
    initialDelayMs: 120_000,
    onReconnect(event) {
      events.push(event);
      if (event.kind === 'retrying') waiting.resolve();
    },
  },
);
try {
  const first = await client.session();
  await first.publish(topic, 'before');
  assert.equal(await received.promise, 'before');
  received = Promise.withResolvers<string>();
  const restart = spawn('bash', [launcher, '--restart', broker], { stdio: ['ignore', 'pipe', 'inherit'] });
  const [stdout] = await Promise.all([text(restart.stdout), once(restart, 'exit')]);
  assert.equal(restart.exitCode, 0, 'EMQX did not restart');
  assert.match(stdout.trim(), /^127\.0\.0\.1:\d+$/u);
  port = Number(stdout.split(':')[1]);
  await waiting.promise;
  assert.equal(client.retryNow(), true);
  const second = await client.session();
  assert.notEqual(second, first);
  assert.deepEqual(
    events.map((event) => event.kind),
    ['connected', 'retrying', 'connected'],
  );
  const connected = events.at(-1);
  assert.ok(connected?.kind === 'connected');
  assert.equal(connected.generation, 2);
  assert.equal(connected.previous?.kind, 'error');
  assert.equal(connected.resumed, false);
  const [restored] = connected.subscriptions;
  assert.ok(restored && 'result' in restored);
  assert.equal(restored.result.grantedQos, 0);
  await second.publish(topic, 'after');
  assert.equal(await received.promise, 'after');
  console.log('The client restored its subscription and received an echo after EMQX restarted.');
} finally {
  await client.disconnect();
}
