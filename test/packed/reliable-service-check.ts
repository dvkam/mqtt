import assert from 'node:assert/strict';
import { spawn, type ChildProcess } from 'node:child_process';
import { on, once } from 'node:events';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { connect, createServer, Socket } from 'node:net';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';
import { DatabaseSync } from 'node:sqlite';
import { readExample } from './read-example.ts';

// Runs both programs of docs/recipes/reliable-service.md in a directory that has the package installed. The service
// reaches the broker through a proxy, so that this check can cut its connection. Needs a broker on MQTT_PORT.
const [consumer] = process.argv.slice(2);
assert.ok(consumer !== undefined && consumer !== '', 'Expected a directory with the package installed');
const port = Number(process.env['MQTT_PORT'] ?? '1883');
const page = 'docs/recipes/reliable-service.md';
// Inside the consumer, so that Node finds the package. The service creates its databases in its working directory.
const directory = mkdtempSync(join(resolve(consumer), 'reliable-service-'));

const sockets = new Set<Socket>();
const proxy = createServer().listen(0, '127.0.0.1');
async function forward(): Promise<void> {
  for await (const event of on(proxy, 'connection', { close: ['close'] })) {
    const near: unknown = event[0];
    assert.ok(near instanceof Socket);
    const far = connect(port, '127.0.0.1');
    sockets.add(near);
    near.pipe(far).pipe(near);
    for (const socket of [near, far]) {
      socket.on('error', () => {});
      socket.on('close', () => {
        sockets.delete(near);
        near.destroy();
        far.destroy();
      });
    }
  }
}
const forwarding = forward();
await once(proxy, 'listening');
const address = proxy.address();
assert.ok(address !== null && typeof address !== 'string');

function example(heading: string, name: string, to: number): string {
  const file = join(directory, name);
  const text = readExample(page, heading, 'js');
  assert.match(text, /port: 1883,/u, 'The example has to name the port that this check replaces');
  writeFileSync(file, text.replace('port: 1883,', `port: ${String(to)},`));
  return file;
}
const service = example('## The service', 'service.mjs', address.port);
const request = example('## Send a command and wait for the answer', 'request.mjs', port);

const badRequest = join(directory, 'bad-request.mjs');
const requestText = readFileSync(request, 'utf8');
assert.match(requestText, /celsius: 21 /u);
writeFileSync(badRequest, requestText.replace('celsius: 21 ', "celsius: 'warm' "));

const observer = join(directory, 'observer.mjs');
writeFileSync(
  observer,
  `import { createTcpClient } from 'mqtt';
const session = await createTcpClient({
  host: '127.0.0.1',
  port: ${String(port)},
  clientId: 'reliable-service-observer',
  onMessage: ({ topic, payload }) => console.log(topic.split('/').at(-1), payload.toString()),
}).connect();
await session.subscribe('plant/7/status', { qos: 1 });
await session.subscribe('plant/7/temperature', { qos: 1 });
console.log('Ready');
`,
);

const children: ChildProcess[] = [];
function start(file: string) {
  const child = spawn(process.execPath, [file], { cwd: directory, stdio: ['ignore', 'pipe', 'inherit'] });
  children.push(child);
  const lines: string[] = [];
  const waiting = new Set<() => void>();
  createInterface({ input: child.stdout }).on('line', (line) => {
    lines.push(line);
    for (const check of waiting) check();
  });
  let read = 0;
  return {
    child,
    /** The next line that starts with `text`, after the line that the last call returned. */
    async next(text: string): Promise<string> {
      const found = Promise.withResolvers<string>();
      const check = (): void => {
        const index = lines.findIndex((line, at) => at >= read && line.startsWith(text));
        if (index < 0) return;
        read = index + 1;
        found.resolve(lines[index] ?? '');
      };
      const timer = setTimeout(() => {
        found.reject(new Error(`No line starts with "${text}" in ${JSON.stringify(lines)}`));
      }, 15_000);
      waiting.add(check);
      check();
      try {
        return await found.promise;
      } finally {
        clearTimeout(timer);
        waiting.delete(check);
      }
    },
  };
}
async function checkRequest(): Promise<void> {
  assert.equal(await start(request).next('Answer'), 'Answer {"ok":true,"target":21}');
}

try {
  const seen = start(observer);
  await seen.next('Ready');
  const first = start(service);
  await first.next('Connected');
  await seen.next('status online');
  await seen.next('temperature {"id":');
  await checkRequest();
  assert.equal(await start(badRequest).next('Answer'), 'Answer {"ok":false}');

  for (const socket of sockets) socket.destroy();
  await first.next('Retrying after');
  await seen.next('status offline');
  await first.next('Connected');
  await seen.next('status online');
  await checkRequest();

  const killed = once(first.child, 'exit');
  first.child.kill('SIGKILL');
  await killed;
  await seen.next('status offline');
  // The client refuses a topic with a wildcard, and the next service has to keep the message and continue.
  const store = new DatabaseSync(join(directory, 'plant-7.db'));
  store.exec("INSERT INTO outbox (topic, body) VALUES ('plant/#', 'refused')");
  const second = start(service);
  await second.next('Connected');
  await seen.next('status online');
  await seen.next('temperature {"id":');
  await checkRequest();

  const exited = once(second.child, 'exit');
  second.child.kill('SIGTERM');
  await seen.next('status offline');
  assert.deepEqual(await exited, [0, null]);
  assert.equal(store.prepare('SELECT body FROM refused').get()?.['body'], 'refused');
  store.close();

  const third = start(service);
  await third.next('Connected');
  proxy.close();
  for (const socket of sockets) socket.destroy();
  await third.next('Retrying after');
  const stopped = once(third.child, 'exit');
  third.child.kill('SIGTERM');
  assert.deepEqual(await stopped, [0, null]);
  console.log(
    'Reliable service recipe answered commands across a lost connection and a killed process, and stopped during an outage',
  );
} finally {
  for (const child of children) child.kill('SIGKILL');
  if (proxy.listening) proxy.close();
  for (const socket of sockets) socket.destroy();
  await forwarding;
  rmSync(directory, { recursive: true, force: true });
}
