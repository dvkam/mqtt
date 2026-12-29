import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync } from 'node:fs';
import { Session } from 'node:inspector/promises';
import { fileURLToPath } from 'node:url';
import { createTcpClient, type ReadonlyBytes } from 'durable-mqtt';
import { summarizeLatencies } from '../experiments/latencies.ts';

// Runs the same workload with this client, MQTT.js, u8-mqtt and Opifex over TCP against one broker. Each run has its own
// process, so no client pays for the compiled code or the garbage of another one. docs/client-comparison.md says how to
// install the packages next to this file.
const port = Number(process.env['MQTT_PORT'] ?? '1883');
const rounds = Number(process.env['MQTT_TEST_ROUNDS'] ?? '8');
const payloadBytes = 64;
// The default limit of unfinished publications of this client, and the Receive Maximum that every client gets.
const burst = 32;

type Qos = 0 | 1 | 2;
interface Peer {
  readonly publish: (payload: ReadonlyBytes) => Promise<void>;
  readonly close: () => Promise<void>;
}
type Receive = (payload: ReadonlyBytes) => void;
/** `noDelay` turns Nagle's algorithm off. This client always does that. */
type OpenPeer = (topic: string, qos: Qos, noDelay: boolean, receive: Receive) => Promise<Peer>;

type Method = (...parameters: readonly unknown[]) => unknown;

/** Calls a method of a package that has no types here. */
function call(target: unknown, name: string, ...parameters: readonly unknown[]): unknown {
  assert.ok((typeof target === 'object' && target !== null) || typeof target === 'function', `No object with ${name}`);
  const method: unknown = Reflect.get(target, name);
  assert.ok(isMethod(method), `${name} is not a function`);
  return Reflect.apply(method, target, parameters);
}

function isMethod(value: unknown): value is Method {
  return typeof value === 'function';
}

function field(target: unknown, name: string): unknown {
  assert.ok(typeof target === 'object' && target !== null, `No object with ${name}`);
  return Reflect.get(target, name);
}

/** The packages are installed next to a copy of this file, so the types of this repository do not know them. */
async function load(name: string): Promise<unknown> {
  const module: unknown = await import(name);
  return module;
}

function payloadOf(message: unknown): ReadonlyBytes {
  const payload = field(message, 'payload');
  assert.ok(payload instanceof Uint8Array);
  return payload;
}

const openThis: OpenPeer = async (topic, qos, _noDelay, receive) => {
  const onMessage = (message: Readonly<{ payload: ReadonlyBytes }>): void => {
    receive(message.payload);
  };
  const session: unknown = await createTcpClient({
    host: '127.0.0.1',
    port,
    clientId: 'comparison',
    receiveMaximum: burst,
    onMessage,
  }).connect();
  // Through `call` like the other clients, so that the cost of the adapter is the same.
  await call(session, 'subscribe', topic, { qos });
  return {
    publish: async (payload) => {
      await call(session, 'publish', topic, payload, { qos });
    },
    close: async () => {
      await call(session, 'disconnect');
    },
  };
};

const openMqttJs: OpenPeer = async (topic, qos, noDelay, receive) => {
  const module = await load('mqttjs');
  const client = await call(field(module, 'default'), 'connectAsync', `mqtt://127.0.0.1:${String(port)}`, {
    protocolVersion: 5,
    clientId: 'comparison',
    reconnectPeriod: 0,
    properties: { receiveMaximum: burst },
  });
  if (noDelay) call(field(client, 'stream'), 'setNoDelay', true);
  call(client, 'on', 'message', (_topic: unknown, payload: unknown) => {
    assert.ok(payload instanceof Uint8Array);
    receive(payload);
  });
  await call(client, 'subscribeAsync', topic, { qos });
  return {
    publish: async (payload) => {
      await call(client, 'publishAsync', topic, payload, { qos });
    },
    close: async () => {
      await call(client, 'endAsync');
    },
  };
};

const openU8: OpenPeer = async (topic, qos, noDelay, receive) => {
  const client = call(await load('u8-mqtt'), 'mqtt_v5');
  await call(client, 'with_tcp', port, '127.0.0.1', { noDelay });
  await call(client, 'connect', { client_id: 'comparison', flags: { clean_start: true }, props: { receive_maximum: burst } });
  call(client, 'on_topic', topic, false, (packet: unknown) => {
    receive(payloadOf(packet));
  });
  await call(client, 'subscribe', [[topic, { qos }]]);
  return {
    // `pub` of 0.6.7 throws a TypeError at QoS 0, because it passes null as the key of an answer. `_send` works without one.
    publish: async (payload) => {
      await (qos === 0 ? call(client, '_send', 'publish', { topic, payload, qos }) : call(client, 'pub', { topic, payload, qos }));
    },
    close: async () => {
      await call(client, 'disconnect');
    },
  };
};

const openOpifex: OpenPeer = async (topic, qos, noDelay, receive) => {
  const TcpClient = field(await load('@seriousme/opifex/tcpClient'), 'TcpClient');
  assert.ok(isMethod(TcpClient));
  const client: unknown = Reflect.construct(TcpClient, []);
  if (noDelay) {
    // The client has no option for this, so the test reaches the socket through the method that a subclass overrides.
    const connect = field(client, 'connectMQTT');
    assert.ok(isMethod(connect));
    const connectWithoutDelay = async (...parameters: readonly unknown[]): Promise<unknown> => {
      const connection = await Reflect.apply(connect, client, parameters);
      call(field(connection, 'socket'), 'setNoDelay', true);
      return connection;
    };
    assert.ok(typeof client === 'object' && client !== null && Reflect.set(client, 'connectMQTT', connectWithoutDelay));
  }
  const onPacket = (packet: unknown): void => {
    receive(payloadOf(packet));
  };
  assert.ok(typeof client === 'object' && client !== null && Reflect.set(client, 'onPacket', onPacket));
  await call(client, 'connect', {
    url: new URL(`mqtt://127.0.0.1:${String(port)}`),
    options: { protocolLevel: 5, clientId: 'comparison', clean: true, keepAlive: 60, properties: { receiveMaximum: burst } },
  });
  const subscription = { topicFilter: topic, qos, noLocal: false, retainAsPublished: false, retainHandling: 0 };
  await call(client, 'subscribe', { subscriptions: [subscription] });
  return {
    publish: async (payload) => {
      await call(client, 'publish', { topic, payload, qos });
    },
    close: async () => {
      await call(client, 'disconnect');
    },
  };
};

const clients = [
  { name: 'durable-mqtt', directory: 'durable-mqtt', open: openThis, noDelay: [true], highestQos: 2 },
  { name: 'MQTT.js', directory: 'mqttjs', open: openMqttJs, noDelay: [true, false], highestQos: 2 },
  { name: 'u8-mqtt', directory: 'u8-mqtt', open: openU8, noDelay: [true, false], highestQos: 1 },
  { name: 'Opifex', directory: '@seriousme/opifex', open: openOpifex, noDelay: [true, false], highestQos: 2 },
] as const;

interface Result {
  readonly perSecond: number;
  readonly cpuMicroseconds: number;
  readonly p50: number;
  readonly p99: number;
  readonly bytes: number;
}

/** Sends numbered messages to itself and checks that each one arrives once, in order and with its length. */
class Workload {
  private next = 0;
  private awaited = -1;
  private arrived = (): void => {};
  private readonly peer: Peer;

  private constructor(peer: Peer) {
    this.peer = peer;
  }

  static async open(open: OpenPeer, qos: Qos, noDelay: boolean): Promise<Workload> {
    const inbox: { workload?: Workload } = {};
    const topic = `comparison/${String(process.pid)}`;
    const peer = await open(topic, qos, noDelay, (payload) => {
      inbox.workload?.receive(payload);
    });
    return (inbox.workload = new Workload(peer));
  }

  receive(payload: ReadonlyBytes): void {
    const sequence = new DataView(payload.buffer, payload.byteOffset, payload.length).getUint32(0);
    assert.equal(payload.length, payloadBytes);
    assert.equal(sequence, this.next, 'A message is missing, arrived twice or arrived out of order');
    this.next++;
    if (sequence === this.awaited) this.arrived();
  }

  /** Publishes `size` messages at once and waits for all of them to finish and to come back. */
  async exchange(size: number): Promise<void> {
    const first = this.awaited + 1;
    this.awaited += size;
    const echoed = new Promise<void>((resolve) => {
      this.arrived = resolve;
    });
    const published = Array.from({ length: size }, async (_, index) => {
      const payload = Buffer.alloc(payloadBytes, 0x61);
      payload.writeUInt32BE(first + index, 0);
      await this.peer.publish(payload);
    });
    await Promise.all(published);
    await echoed;
  }

  /** Repeats exchanges for a time and returns the milliseconds that each one took. */
  async repeat(size: number, milliseconds: number): Promise<number[]> {
    const samples: number[] = [];
    const end = performance.now() + milliseconds;
    for (let started = performance.now(); started < end; started = performance.now()) {
      await this.exchange(size);
      samples.push(performance.now() - started);
    }
    return samples;
  }

  async close(): Promise<void> {
    await this.peer.close();
  }
}

async function sampledBytes(work: () => Promise<number>): Promise<number> {
  const profiler = new Session();
  profiler.connect();
  await profiler.post('HeapProfiler.startSampling', {
    samplingInterval: 16_384,
    includeObjectsCollectedByMajorGC: true,
    includeObjectsCollectedByMinorGC: true,
  });
  const messages = await work();
  const { profile } = await profiler.post('HeapProfiler.stopSampling');
  profiler.disconnect();
  const samples = field(profile, 'samples');
  assert.ok(Array.isArray(samples));
  let bytes = 0;
  for (const sample of samples) {
    const size = field(sample, 'size');
    assert.ok(typeof size === 'number');
    bytes += size;
  }
  return bytes / messages;
}

/** One client at one QoS in this process. The allocation comes last, because the profiler slows the client. */
async function measure(open: OpenPeer, qos: Qos, noDelay: boolean): Promise<Result> {
  const workload = await Workload.open(open, qos, noDelay);
  await workload.repeat(burst, 700);
  await workload.repeat(1, 100);
  const cpu = process.cpuUsage();
  const bursts = await workload.repeat(burst, 500);
  const { user, system } = process.cpuUsage(cpu);
  const { p50, p99 } = summarizeLatencies(await workload.repeat(1, 500));
  const bytes = await sampledBytes(async () => (await workload.repeat(burst, 300)).length * burst);
  await workload.close();
  const messages = bursts.length * burst;
  const seconds = bursts.reduce((sum, value) => sum + value, 0) / 1000;
  return { perSecond: messages / seconds, cpuMicroseconds: (user + system) / messages, p50, p99, bytes };
}

function parseResult(output: string): Result {
  // u8-mqtt logs its connection states before the result.
  const value: unknown = JSON.parse(output.trimEnd().split('\n').at(-1) ?? '');
  const read = (name: string): number => {
    const number = field(value, name);
    assert.ok(typeof number === 'number');
    return number;
  };
  return {
    perSecond: read('perSecond'),
    cpuMicroseconds: read('cpuMicroseconds'),
    p50: read('p50'),
    p99: read('p99'),
    bytes: read('bytes'),
  };
}

function version(directory: string): string {
  const manifest: unknown = JSON.parse(readFileSync(new URL(`../node_modules/${directory}/package.json`, import.meta.url), 'utf8'));
  return String(field(manifest, 'version'));
}

function median(values: readonly number[]): number {
  return summarizeLatencies(values).p50;
}

/** The fixed seed gives every pass with the same number of rounds the same orders. */
let seed = 1;
function shuffled<Item>(items: readonly Item[]): Item[] {
  return items
    .map((item) => {
      seed = (seed * 48_271) % 2_147_483_647;
      return { item, key: seed };
    })
    .toSorted((one, other) => one.key - other.key)
    .map(({ item }) => item);
}

function compare(): void {
  const lines = [
    '| QoS | Client | Messages per second | CPU time per message | p50 | p99 | Sampled bytes per message |',
    '| --- | --- | ---: | ---: | ---: | ---: | ---: |',
  ];
  for (const qos of [0, 1, 2] as const) {
    const runs: { name: string; noDelay: boolean; results: Result[] }[] = clients
      .filter(({ highestQos }) => qos <= highestQos)
      .flatMap(({ name, noDelay }) => noDelay.map((option) => ({ name, noDelay: option, results: [] })));
    for (let round = 0; round < rounds; round++)
      // A fixed order can give one client the slow state of the machine in every round.
      for (const { name, noDelay, results } of shuffled(runs)) {
        // Three runs are enough for the rows with Nagle's algorithm on. At QoS 1 and QoS 2 they are about 30 times slower.
        if (!noDelay && round >= 3) continue;
        const parameters = [fileURLToPath(import.meta.url), name, String(qos), String(noDelay)];
        const result = parseResult(execFileSync(process.execPath, parameters, { encoding: 'utf8', timeout: 20_000 }));
        results.push(result);
        console.error(JSON.stringify({ round, qos, name, noDelay, ...result }));
      }
    for (const { name, noDelay, results } of runs) {
      const cell = (pick: (result: Result) => number, digits: number, unit: string): string =>
        `${median(results.map(pick)).toLocaleString('en', { maximumFractionDigits: digits, minimumFractionDigits: digits })} ${unit}`;
      const range = (pick: (result: Result) => number): string => {
        const values = results.map(pick);
        const [middle, low, high] = [median(values), Math.min(...values), Math.max(...values)].map((value) =>
          Math.round(value).toLocaleString('en'),
        );
        return `${String(middle)} (${String(low)} to ${String(high)})`;
      };
      lines.push(
        `| ${[
          String(qos),
          noDelay ? name : `${name}, Nagle on`,
          range(({ perSecond }) => perSecond),
          cell(({ cpuMicroseconds }) => cpuMicroseconds, 1, 'µs'),
          cell(({ p50 }) => p50, 3, 'ms'),
          cell(({ p99 }) => p99, 3, 'ms'),
          range(({ bytes }) => bytes),
        ].join(' | ')} |`,
      );
    }
  }
  console.log(`Node ${process.version}. ${clients.map(({ name, directory }) => `${name} ${version(directory)}`).join(', ')}.\n`);
  console.log(lines.join('\n'));
}

const [name, level, option] = process.argv.slice(2);
if (name === undefined) compare();
else {
  const client = clients.find((entry) => entry.name === name);
  assert.ok(client !== undefined && (level === '0' || level === '1' || level === '2'));
  const result = await measure(client.open, level === '0' ? 0 : level === '1' ? 1 : 2, option === 'true');
  console.log(JSON.stringify(result));
  process.exit(0);
}
