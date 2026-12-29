// Bundles the packed client with Wrangler and runs it in workerd, the runtime of Cloudflare Workers, against Mosquitto.
// Usage: cloudflare.ts <consumer directory> <empty directory>. It installs Wrangler into the empty directory.
import assert from 'node:assert/strict';
import { execFileSync, spawn, spawnSync, type ChildProcess } from 'node:child_process';
import { once } from 'node:events';
import { cpSync, mkdirSync, symlinkSync, writeFileSync } from 'node:fs';
import { connect, createServer } from 'node:net';
import { join, resolve } from 'node:path';
import { setTimeout as delay } from 'node:timers/promises';
import { readExample } from './read-example.ts';

const [consumer, target] = process.argv.slice(2);
assert.ok(consumer !== undefined && target !== undefined, 'Usage: cloudflare.ts <consumer directory> <empty directory>');
const root = resolve(target);
const wranglerVersion = '4.177.0';
// The runtime reads the date from the configuration. A later one could change its behavior between two runs.
const date = '2026-12-01';
const processes: ChildProcess[] = [];

/** Ports that nothing listens on now. */
async function freePorts(count: number): Promise<number[]> {
  const servers = Array.from({ length: count }, () => createServer().listen(0, '127.0.0.1'));
  const ports: number[] = [];
  for (const server of servers) {
    if (!server.listening) await once(server, 'listening');
    const address = server.address();
    assert.ok(address !== null && typeof address === 'object');
    ports.push(address.port);
  }
  for (const server of servers) {
    server.close();
    await once(server, 'close');
  }
  return ports;
}

async function listening(port: number): Promise<void> {
  for (let trial = 0; trial < 100; trial++) {
    const socket = connect(port, '127.0.0.1');
    try {
      await once(socket, 'connect');
      return;
    } catch {
      await delay(100);
    } finally {
      socket.destroy();
    }
  }
  throw new Error('Nothing listens on port ' + String(port));
}

const openssl = (...args: readonly string[]): void => {
  execFileSync('openssl', args, { cwd: root, stdio: ['ignore', 'ignore', 'pipe'] });
};
const wrangler = (name: string) =>
  spawnSync(
    process.execPath,
    [
      join(root, 'node_modules/wrangler/bin/wrangler.js'),
      'deploy',
      name,
      '--dry-run',
      '--outdir',
      'out',
      '--config',
      'wrangler.json',
    ],
    { cwd: root, encoding: 'utf8', timeout: 60_000, env: { ...process.env, WRANGLER_SEND_METRICS: 'false', CI: 'true' } },
  );

mkdirSync(root, { recursive: true });
writeFileSync(join(root, 'package.json'), '{"private":true,"type":"module"}\n');
execFileSync('npm', ['install', '--ignore-scripts', '--no-audit', '--no-fund', 'wrangler@' + wranglerVersion], {
  cwd: root,
  stdio: 'inherit',
});
symlinkSync(join(resolve(consumer), 'node_modules/durable-mqtt'), join(root, 'node_modules/durable-mqtt'));
cpSync(join(import.meta.dirname, 'cloudflare-worker.ts'), join(root, 'client.ts'));
writeFileSync(
  join(root, 'guide.mjs'),
  readExample('docs/recipes/cloudflare-workers.md', '## Publish a reading for each request', 'js'),
);
const [tcp = 0, tls = 0, webSocket = 0, client = 0, guide = 0, vpc = 0, untrusted = 0] = await freePorts(7);
// Workers VPC ignores the address. The bindings below connect to it, so it has to name the test broker.
const address = 'broker.internal.example:8883';
const vpcGuide = readExample('docs/recipes/cloudflare-workers.md', '## Use your own certificate authority (beta)', 'js');
assert.ok(vpcGuide.includes(address));
writeFileSync(join(root, 'vpc.mjs'), vpcGuide.replace(address, 'localhost:' + String(tls)));
writeFileSync(join(root, 'wrangler.json'), JSON.stringify({ name: 'packed-check', compatibility_date: date }));

// Wrangler has to name the entries that need a file or the ws package when it builds, not when a request arrives.
for (const entry of ['ws', 'outbox', 'session-file']) {
  writeFileSync(join(root, 'refused.mjs'), `import * as entry from 'durable-mqtt/${entry}';\nexport default entry;\n`);
  const { status, stdout, stderr } = wrangler('refused.mjs');
  assert.notEqual(status, 0, entry);
  assert.match(stdout + stderr, new RegExp('durable-mqtt/' + entry, 'u'));
}
for (const name of ['client.ts', 'guide.mjs', 'vpc.mjs']) {
  const { status, stdout, stderr } = wrangler(name);
  assert.equal(status, 0, stdout + stderr);
}

openssl(
  'req',
  '-x509',
  '-newkey',
  'rsa:2048',
  '-nodes',
  '-days',
  '1',
  '-subj',
  '/CN=MQTT test CA',
  '-keyout',
  'ca.key',
  '-out',
  'ca.pem',
);
openssl('req', '-new', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=localhost', '-keyout', 'server.key', '-out', 'server.csr');
writeFileSync(join(root, 'server.ext'), 'subjectAltName=DNS:localhost\nextendedKeyUsage=serverAuth\n');
openssl(
  ...['x509', '-req', '-in', 'server.csr', '-CA', 'ca.pem', '-CAkey', 'ca.key', '-CAcreateserial', '-days', '1'],
  ...['-extfile', 'server.ext', '-out', 'server.pem'],
);

writeFileSync(
  join(root, 'broker.conf'),
  `allow_anonymous true
listener ${tcp} 127.0.0.1
listener ${tls} 127.0.0.1
certfile ${root}/server.pem
keyfile ${root}/server.key
listener ${webSocket} 127.0.0.1
protocol websockets
`,
);
const string = (name: string, value: string): string => `(name = "${name}", text = "${value}")`;
const json = (name: string, value: number): string => `(name = "${name}", json = "${value}")`;
const worker = (name: string, bindings: readonly string[], extra = ''): string =>
  `(name = "${name}", worker = (modules = [(name = "main", esModule = embed "out/${name}.js")],
    compatibilityDate = "${date}", bindings = [${bindings.join(', ')}]${extra}))`;
// The runtime trusts the test authority. A Worker cannot add one itself.
writeFileSync(
  join(root, 'workerd.capnp'),
  `using Workerd = import "/workerd/workerd.capnp";
const config :Workerd.Config = (
  services = [
    ${worker(
      'client',
      [
        json('TCP_PORT', tcp),
        json('TLS_PORT', tls),
        json('WS_PORT', webSocket),
        '(name = "RELAY", durableObjectNamespace = "Relay")',
      ],
      `,
    durableObjectNamespaces = [(className = "Relay", uniqueKey = "relay")], durableObjectStorage = (inMemory = void)`,
    )},
    ${worker('guide', [string('MQTT_HOST', 'localhost'), string('MQTT_PORT', String(tls))])},
    ${worker('vpc', ['(name = "BROKER", service = "internet")'])},
    ${worker('vpc', ['(name = "BROKER", service = "public")']).replace('name = "vpc"', 'name = "untrusted"')},
    (name = "public", network = (allow = ["127.0.0.1/32"], tlsOptions = (trustBrowserCas = true))),
    (name = "internet", network = (allow = ["127.0.0.1/32"], tlsOptions = (trustedCertificates = [embed "ca.pem"])))
  ],
  sockets = [
    (name = "client", address = "127.0.0.1:${client}", http = (), service = "client"),
    (name = "guide", address = "127.0.0.1:${guide}", http = (), service = "guide"),
    (name = "vpc", address = "127.0.0.1:${vpc}", http = (), service = "vpc"),
    (name = "untrusted", address = "127.0.0.1:${untrusted}", http = (), service = "untrusted")
  ]
);
`,
);

try {
  processes.push(
    spawn('bash', [join(import.meta.dirname, 'mosquitto-container.sh'), '-c', join(root, 'broker.conf')], {
      env: { ...process.env, MQTT_BROKER_DIR: root },
      stdio: ['ignore', 'ignore', 'inherit'],
    }),
    spawn(join(root, 'node_modules/@cloudflare/workerd-linux-64/bin/workerd'), ['serve', 'workerd.capnp'], {
      cwd: root,
      stdio: 'inherit',
    }),
  );
  await Promise.race([
    Promise.all([tcp, tls, webSocket, client, guide, vpc, untrusted].map(listening)),
    // This rejects too when a program cannot start.
    ...processes.map(async (child) => {
      await once(child, 'exit');
      throw new Error(child.spawnfile + ' ended too early');
    }),
  ]);
  const ask = async (port: number, path: string, request: Readonly<{ object?: boolean; body?: string }> = {}): Promise<unknown> => {
    const response = await fetch(`http://127.0.0.1:${port}${path}`, {
      method: request.body === undefined ? 'GET' : 'POST',
      ...(request.body === undefined ? {} : { body: request.body }),
      headers: request.object === true ? { 'x-object': '1' } : {},
      signal: AbortSignal.timeout(15_000),
    });
    const text = await response.text();
    assert.ok(response.ok, path + ' answered ' + String(response.status) + ' ' + text);
    return JSON.parse(text);
  };
  for (const path of ['/tcp', '/websocket']) {
    assert.deepEqual(await ask(client, path), ['qos 0', 'qos 1', 'qos 2'], path);
    assert.deepEqual(await ask(client, path, { object: true }), ['qos 0', 'qos 1', 'qos 2'], path + ' in a Durable Object');
  }
  // A Durable Object can keep a session open between two requests.
  assert.deepEqual(await ask(client, '/kept', { object: true }), ['message 1']);
  assert.deepEqual(await ask(client, '/kept', { object: true }), ['message 1', 'message 2']);
  assert.equal(await ask(client, '/ca'), 'ERR_MQTT_INVALID_ARGUMENT');
  assert.equal(await ask(client, '/tls'), 'connected');
  // The same broker with the same certificate, by an address that the certificate does not name.
  assert.notEqual(await ask(client, '/wrong-host'), 'connected');
  // Mosquitto answers 16, because nobody subscribes to the topic of the guide.
  assert.deepEqual(await ask(guide, '/', { body: '21.5' }), { reasonCode: 16 });
  assert.deepEqual(await ask(vpc, '/', { body: '21.5' }), { reasonCode: 16 });
  // The same program with a binding that does not trust the test authority.
  await assert.rejects(ask(untrusted, '/', { body: '21.5' }), /answered 500/u);
  console.log(`Cloudflare Worker passed over TCP, TLS, WebSocket and a service binding with Wrangler ${wranglerVersion}`);
} finally {
  for (const child of processes) child.kill();
}
