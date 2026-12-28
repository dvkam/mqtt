import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { readExample } from './read-example.ts';

const [consumer, broker] = process.argv.slice(2);
assert.ok(consumer !== undefined && consumer !== '', 'Pass the packed consumer directory');
assert.ok(broker !== undefined && broker !== '', 'Pass the directory containing ca.pem');

const tls = readExample('docs/tcp-tls.md', '## Trust a private CA', 'js');
assert.ok(tls.includes("host: 'broker.example'"));
for (const [file, example, expected] of [
  ['echo-ws.mjs', readExample('README.md', '## Node WebSocket', 'js'), 'Received an echo on example/echo'],
  ['tls.mjs', tls.replace("host: 'broker.example'", "host: 'localhost', port: 18888"), 'Broker answered the ping over TLS'],
] as const) {
  const path = resolve(consumer, file);
  writeFileSync(path, example);
  const output: string = execFileSync(process.execPath, [path], { cwd: broker, encoding: 'utf8', timeout: 10_000 });
  assert.equal(output.trim(), expected);
  console.log(file + ' passed');
}

// The launcher restarts Mosquitto when this example reports its first subscription.
const reconnect = readExample('docs/reconnect.md', '## Try a reconnect', 'js');
assert.ok(reconnect.includes("host: '127.0.0.1'"));
writeFileSync(resolve(consumer, 'guide-reconnect.mjs'), reconnect.replace("host: '127.0.0.1'", "host: '127.0.0.1', port: 18891"));
