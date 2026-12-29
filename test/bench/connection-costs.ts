import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync, rmSync, writeFileSync } from 'node:fs';
import { stripTypeScriptTypes } from 'node:module';
import { setTimeout } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';

// Measures what a process pays before its first message and for each connection, with this client and with MQTT.js.
// Each measurement has its own process. docs/client-comparison.md says how to install the packages next to this file.
const port = Number(process.env['MQTT_PORT'] ?? '1883');
const topic = 'bench/connection';
const modes = ['start', 'repeat', 'idle'] as const;
const packages = ['durable-mqtt', 'mqttjs'] as const;
/** The runs of each mode for each package. A start is short and spreads widely, so it runs more often. */
const runs = { start: 12, repeat: 3, idle: 2 } as const;

interface Connection {
  readonly publish: () => Promise<unknown>;
  readonly end: () => Promise<unknown>;
}
type Open = (index: number) => Promise<Connection>;
type Method = (...parameters: readonly unknown[]) => unknown;

function isMethod(value: unknown): value is Method {
  return typeof value === 'function';
}

/** Calls a method of MQTT.js, whose types this repository does not know. */
function call(target: unknown, name: string, ...parameters: readonly unknown[]): unknown {
  assert.ok((typeof target === 'object' && target !== null) || typeof target === 'function', `No object with ${name}`);
  const method: unknown = Reflect.get(target, name);
  assert.ok(isMethod(method), `${name} is not a function`);
  return Reflect.apply(method, target, parameters);
}

async function load(name: string): Promise<Open> {
  const host = '127.0.0.1';
  const clientId = (index: number) => `connection-${process.pid}-${index}`;
  if (name === 'durable-mqtt') {
    const { createTcpClient } = await import('durable-mqtt');
    return async (index) => {
      const session = await createTcpClient({ host, port, clientId: clientId(index) }).connect();
      return { publish: async () => session.publish(topic, 'x', { qos: 1 }), end: async () => session.disconnect() };
    };
  }
  const module: unknown = await import(name);
  assert.ok(typeof module === 'object' && module !== null && 'default' in module);
  const mqttjs = module.default;
  return async (index) => {
    const options = { host, port, protocolVersion: 5, clientId: clientId(index), reconnectPeriod: 0 };
    const session = await call(mqttjs, 'connectAsync', options);
    return {
      publish: async () => await call(session, 'publishAsync', topic, 'x', { qos: 1 }),
      end: async () => await call(session, 'endAsync'),
    };
  };
}

function cpuMilliseconds(): number {
  const { user, system } = process.cpuUsage();
  return (user + system) / 1000;
}

/** The time from the start of the process to the first PUBACK. `importMs` and `connectMs` are parts of it. */
async function start(name: string) {
  const began = performance.now();
  const open = await load(name);
  const loaded = performance.now();
  const connection = await open(0);
  const connected = performance.now();
  await connection.publish();
  const published = performance.now();
  const used = { cpuMs: cpuMilliseconds(), rssMiB: process.memoryUsage().rss / 2 ** 20 };
  await connection.end();
  return { importMs: loaded - began, connectMs: connected - loaded, firstPubackMs: published, ...used };
}

/** One connection after another in a process that has already opened 500. */
async function repeat(name: string) {
  const open = await load(name);
  for (let index = 0; index < 500; index++) await (await open(index)).end();
  const count = 2000;
  const cpu = cpuMilliseconds();
  const began = performance.now();
  for (let index = 0; index < count; index++) await (await open(index)).end();
  const elapsed = performance.now() - began;
  return { connectionsPerSecond: (count * 1000) / elapsed, cpuUsPerConnection: ((cpuMilliseconds() - cpu) * 1000) / count };
}

/** The memory that 500 connected clients keep, after 20 others have loaded the code. */
async function idle(name: string) {
  const { gc } = globalThis;
  assert.ok(gc, 'Run Node with --expose-gc');
  const open = await load(name);
  const connections: Connection[] = [];
  for (let index = 0; index < 20; index++) connections.push(await open(index));
  const measure = async () => {
    await setTimeout(200);
    gc();
    gc();
    return process.memoryUsage();
  };
  const before = await measure();
  const count = 500;
  for (let index = 0; index < count; index++) connections.push(await open(20 + index));
  const after = await measure();
  await Promise.all(connections.map(async (connection) => connection.end()));
  return {
    heapKiBPerClient: (after.heapUsed - before.heapUsed) / 1024 / count,
    rssKiBPerClient: (after.rss - before.rss) / 1024 / count,
  };
}

const [, , mode, name] = process.argv;
if (mode === undefined) {
  const source = fileURLToPath(import.meta.url);
  // Node strips the types of a .ts file when it starts, which takes longer than importing either client.
  const script = source.replace(/\.ts$/u, `-${process.pid}.mjs`);
  writeFileSync(script, stripTypeScriptTypes(readFileSync(source, 'utf8')), { flag: 'wx' });
  try {
    for (const mode of modes) {
      for (let run = 0; run < runs[mode]; run++) {
        for (const name of run % 2 === 0 ? packages : packages.toReversed()) {
          process.stdout.write(execFileSync(process.execPath, ['--expose-gc', script, mode, name], { encoding: 'utf8' }));
        }
      }
    }
  } finally {
    rmSync(script);
  }
} else {
  assert.ok(name !== undefined && (mode === 'start' || mode === 'repeat' || mode === 'idle'));
  const result = await { start, repeat, idle }[mode](name);
  console.log(JSON.stringify({ node: process.version, mode, name, ...result }));
}
