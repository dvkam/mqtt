// The supervisor asks this fixture to restart only the broker that it created.
import assert from 'node:assert/strict';
import { execFileSync, fork, type ChildProcess } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { connect } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';

const file = process.argv[2];
assert.ok(file !== undefined);
assert.ok(process.getuid && process.getgid);
const user = String(process.getuid()) + ':' + String(process.getgid());
const image = execFileSync('bash', [join(import.meta.dirname, 'mosquitto-container.sh'), '--image'], { encoding: 'utf8' }).trim();
const root = mkdtempSync(join(tmpdir(), 'mqtt-gateway-restart-'));
let current: string | undefined;
let child: ChildProcess | undefined;
function docker(...args: readonly string[]) {
  return execFileSync('docker', args, { encoding: 'utf8', timeout: 12_000 }).trim();
}
function stop() {
  if (current === undefined) return;
  docker('stop', '--timeout', '5', current);
  current = undefined;
}
async function start(dir: string) {
  writeFileSync(
    join(dir, 'mosquitto.conf'),
    'listener 1883\nallow_anonymous true\npersistence true\npersistence_location /store/\n',
  );
  current = docker(
    'run',
    '--rm',
    '-d',
    '--user',
    user,
    '-p',
    '127.0.0.1::1883',
    '--mount',
    'type=bind,source=' + dir + ',target=/store',
    image,
    'mosquitto',
    '-c',
    '/store/mosquitto.conf',
  );
  const port = Number(docker('port', current, '1883/tcp').split(':').pop());
  for (let trial = 0; trial < 60; trial++) {
    const socket = connect(port, '127.0.0.1');
    try {
      await once(socket, 'connect');
      return port;
    } catch {
      await delay(60);
    } finally {
      socket.destroy();
    }
  }
  throw new Error('Temporary Mosquitto fixture did not listen');
}
let store = mkdtempSync(join(root, 'broker-'));
try {
  const port = await start(store);
  child = fork(resolve(file), [], {
    env: { ...process.env, MQTT_TEST_PORT: String(port), MQTT_GATEWAY_RESTART: '1' },
    timeout: 80_000,
  });
  const exit = once(child, 'exit');
  for (const step of ['preserve', 'discard']) {
    const response: readonly unknown[] = await Promise.race([once(child, 'message'), exit]);
    assert.equal(response[0], step);
    stop();
    const bytes = statSync(join(store, 'mosquitto.db')).size;
    assert.ok(bytes > 0);
    console.log('Mosquitto wrote', bytes, 'bytes before the', step, 'test.');
    if (step === 'discard') store = mkdtempSync(join(root, 'broker-'));
    child.send(await start(store));
  }
  await exit;
  assert.equal(child.exitCode, 0);
} finally {
  if (child?.exitCode === null) child.kill('SIGKILL');
  stop();
  rmSync(root, { recursive: true, force: true });
}
