import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { Session } from 'node:inspector/promises';
import { createConnection } from 'node:net';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { createTcpClient, type PublishResult, type ReadonlyBytes } from 'durable-mqtt';
import { summarizeLatencies } from '../experiments/latencies.ts';

// Compares the built client with a bare socket that exchanges the same packets with the same broker. The two take turns
// in one process, so a slow or busy machine slows both. See docs/performance-gate.md before changing a limit.
const limits = [
  { qos: 0, minimumThroughput: 0.5, maximumP99: 4, maximumBytes: 5_300 },
  { qos: 1, minimumThroughput: 0.65, maximumP99: 4, maximumBytes: 13_150 },
] as const;
// The client alone against a writer in memory, in sampled bytes per publish.
const publishLimits = [
  { qos: 0, script: 'packed-qos0.ts', maximumBytes: 1_850 },
  { qos: 1, script: 'packed-qos1-qos2.ts', maximumBytes: 5_320 },
  { qos: 2, script: 'packed-qos1-qos2.ts', maximumBytes: 11_600 },
] as const;
const port = Number(process.env['MQTT_PORT'] ?? '1883');
const pairs = Number(process.env['MQTT_GATE_PAIRS'] ?? '7');
assert.ok(Number.isSafeInteger(pairs) && pairs > 0, 'MQTT_GATE_PAIRS must be a positive integer');

// The socket has to respect the same limit of unacknowledged publications as the client.
const probe = await createTcpClient({ host: '127.0.0.1', port, clientId: 'gate-probe' }).connect();
const brokerQuota = probe.connection.receiveMaximum;
await probe.disconnect();

type Qos = 0 | 1;
interface Peer {
  readonly publish: (payload: ReadonlyBytes) => Promise<void | PublishResult>;
  readonly close: () => Promise<void>;
}
type OpenPeer = (qos: Qos, topic: string, receive: (payload: ReadonlyBytes) => void) => Promise<Peer>;

const payloadBytes = 64;
// The client allows 32 unfinished publications by default. Each burst fills that limit.
const burst = 32;
const messages = 8_000;
const echoes = 1_000;

const openClient: OpenPeer = async (qos, topic, receive) => {
  const onMessage = (message: Readonly<{ payload: ReadonlyBytes }>): void => {
    receive(message.payload);
  };
  const session = await createTcpClient({
    host: '127.0.0.1',
    port,
    clientId: 'gate-client',
    receiveMaximum: burst,
    onMessage,
  }).connect();
  await session.subscribe(topic, { qos });
  return {
    publish: async (payload) => session.publish(topic, payload, { qos }),
    close: async () => session.disconnect(),
  };
};

/** The least that a program can do for the same packets. It knows that every packet here is shorter than 128 bytes. */
const openSocket: OpenPeer = async (qos, topic, receive) => {
  const socket = createConnection({ host: '127.0.0.1', port, noDelay: true });
  const name = Buffer.from(topic);
  const answers = new Map<number, () => void>();
  // MQTT-3.3.4-7: no more unacknowledged QoS 1 publications than the broker allows. The rest wait here.
  const waiting: (() => void)[] = [];
  let places = brokerQuota;
  let nextIdentifier = 1;
  let rest = Buffer.alloc(0);
  const failed = new Promise<never>((_, reject) => {
    socket.once('error', reject);
  });
  failed.catch(() => {});
  const answer = async (identifier: number, packet: ReadonlyBytes): Promise<void> =>
    new Promise((resolve) => {
      answers.set(identifier, resolve);
      socket.write(packet);
    });
  const acknowledged = (identifier: number): void => {
    settle(identifier);
    const start = waiting.shift();
    if (start === undefined) places++;
    else start();
  };
  const settle = (identifier: number): void => {
    const resolve = answers.get(identifier);
    answers.delete(identifier);
    resolve?.();
  };
  socket.on('data', (chunk: string | ReadonlyBytes) => {
    if (typeof chunk === 'string') return;
    const data = rest.length === 0 ? Buffer.from(chunk.buffer, chunk.byteOffset, chunk.length) : Buffer.concat([rest, chunk]);
    let offset = 0;
    while (offset + 2 <= data.length) {
      const end = offset + 2 + data.readUInt8(offset + 1);
      if (end > data.length) break;
      const header = data.readUInt8(offset);
      if (header >> 4 === 3) {
        const identifierAt = offset + 4 + name.length;
        const properties = header === 0x32 ? identifierAt + 2 : identifierAt;
        receive(data.subarray(properties + 1 + data.readUInt8(properties), end));
        if (header === 0x32) socket.write(Uint8Array.of(0x40, 2, data.readUInt8(identifierAt), data.readUInt8(identifierAt + 1)));
      } else if (header === 0x40) acknowledged(data.readUInt16BE(offset + 2));
      else settle(header === 0x20 ? 0 : data.readUInt16BE(offset + 2));
      offset = end;
    }
    rest = Buffer.from(data.subarray(offset));
  });
  const clientId = Buffer.from('gate-socket');
  const connectBody = Buffer.concat([
    Uint8Array.of(0, 4, 0x4d, 0x51, 0x54, 0x54, 5, 2, 0, 0, 3, 0x21, 0, burst, 0, clientId.length),
    clientId,
  ]);
  await Promise.race([failed, answer(0, Buffer.concat([Uint8Array.of(0x10, connectBody.length), connectBody]))]);
  const filter = Buffer.concat([Uint8Array.of(0, 1, 0, 0, name.length), name, Uint8Array.of(qos)]);
  await answer(1, Buffer.concat([Uint8Array.of(0x82, filter.length), filter]));
  return {
    async publish(payload) {
      const identifier = nextIdentifier;
      const packet = Buffer.allocUnsafe(5 + name.length + (qos === 1 ? 2 : 0) + payload.length);
      packet.writeUInt8(qos === 1 ? 0x32 : 0x30, 0);
      packet.writeUInt8(packet.length - 2, 1);
      packet.writeUInt16BE(name.length, 2);
      packet.set(name, 4);
      let at = 4 + name.length;
      if (qos === 1) at = packet.writeUInt16BE(identifier, at);
      at = packet.writeUInt8(0, at);
      packet.set(payload, at);
      if (qos === 0) {
        socket.write(packet);
        return;
      }
      nextIdentifier = identifier === 65_535 ? 1 : identifier + 1;
      if (places > 0) places--;
      else
        await new Promise<void>((resolve) => {
          waiting.push(resolve);
        });
      await answer(identifier, packet);
    },
    async close() {
      await new Promise<void>((resolve) => {
        socket.once('close', () => {
          resolve();
        });
        socket.end(Uint8Array.of(0xe0, 0));
      });
    },
  };
};

/** A client that replaces the first message with one that nobody published. The number of deliveries stays right. */
const openReplacing: OpenPeer = async (qos, topic, receive) => {
  const complete = Promise.withResolvers<void>();
  let arrived = 0;
  const peer = await openClient(qos, topic, (payload) => {
    receive(payload);
    if (++arrived === burst) complete.resolve();
  });
  let count = 0;
  return {
    async close() {
      // The unknown message is the last one, and the workload does not wait for it.
      await complete.promise;
      await peer.close();
    },
    async publish(payload) {
      const sequence = count++;
      if (sequence === 0) return;
      const published = peer.publish(payload);
      if (sequence < burst - 1) {
        await published;
        return;
      }
      const unexpected = Buffer.from(payload);
      unexpected.writeUInt32BE(burst, 0);
      await Promise.all([published, peer.publish(unexpected)]);
    },
  };
};

/** A client that claims success for every second message without sending it. */
const openLossy: OpenPeer = async (qos, topic, receive) => {
  const peer = await openClient(qos, topic, receive);
  let count = 0;
  return {
    close: async () => peer.close(),
    async publish(payload) {
      // The last message of a burst goes out, because the workload waits for its echo.
      if (count++ % 2 === 0) return;
      await peer.publish(payload);
    },
  };
};

interface Run {
  readonly attempted: number;
  readonly rejected: number;
  readonly delivered: number;
  readonly misplaced: number;
  readonly perSecond: number;
}

async function run(open: OpenPeer, qos: Qos, total: number, size: number, record?: (milliseconds: number) => void): Promise<Run> {
  let rejected = 0;
  let delivered = 0;
  let misplaced = 0;
  let next = 0;
  let awaited = -1;
  let arrived = (): void => {};
  const peer = await open(qos, 'gate/' + String(qos), (payload) => {
    const sequence = new DataView(payload.buffer, payload.byteOffset, payload.length).getUint32(0);
    // The number of deliveries alone would miss a message that took the place of another one.
    if (payload.length !== payloadBytes || sequence !== next || sequence >= total) misplaced++;
    next = sequence + 1;
    delivered++;
    if (sequence === awaited) arrived();
  });
  let attempted = 0;
  const started = performance.now();
  while (attempted < total) {
    const sent = performance.now();
    awaited = attempted + size - 1;
    const echoed = new Promise<void>((resolve) => {
      arrived = resolve;
    });
    const outcomes: Promise<void | PublishResult>[] = [];
    for (let index = 0; index < size; index++) {
      const payload = Buffer.alloc(payloadBytes, 0x61);
      payload.writeUInt32BE(attempted++, 0);
      outcomes.push(peer.publish(payload));
    }
    for (const outcome of await Promise.allSettled(outcomes)) if (outcome.status === 'rejected') rejected++;
    await echoed;
    record?.(performance.now() - sent);
  }
  const seconds = (performance.now() - started) / 1000;
  await peer.close();
  return { attempted, rejected, delivered, misplaced, perSecond: attempted / seconds };
}

function deliveryFailures(result: Run): string[] {
  const failures: string[] = [];
  const lost = result.attempted - result.rejected - result.delivered;
  if (result.rejected > 0) failures.push(`${String(result.rejected)} publications were rejected`);
  if (lost !== 0) failures.push(`${String(lost)} of ${String(result.attempted)} accepted messages did not arrive`);
  if (result.misplaced > 0)
    failures.push(`${String(result.misplaced)} messages arrived twice, out of order, unexpectedly or with another length`);
  return failures;
}

function median(values: readonly number[]): number {
  const sorted = values.toSorted((first, second) => first - second);
  const middle = sorted[Math.floor(sorted.length / 2)];
  assert.ok(middle !== undefined);
  return middle;
}

async function p99(open: OpenPeer, qos: Qos): Promise<number> {
  const samples: number[] = [];
  const record = (milliseconds: number): void => {
    samples.push(milliseconds);
  };
  assert.deepEqual(deliveryFailures(await run(open, qos, echoes, 1, record)), []);
  return summarizeLatencies(samples).p99;
}

async function allocated(qos: Qos): Promise<number> {
  const profiler = new Session();
  profiler.connect();
  await profiler.post('HeapProfiler.startSampling', {
    samplingInterval: 16_384,
    includeObjectsCollectedByMajorGC: true,
    includeObjectsCollectedByMinorGC: true,
  });
  await run(openClient, qos, messages, burst);
  const { profile } = await profiler.post('HeapProfiler.stopSampling');
  profiler.disconnect();
  assert.ok('samples' in profile && Array.isArray(profile.samples));
  let bytes = 0;
  const samples: readonly unknown[] = profile.samples;
  for (const sample of samples) {
    assert.ok(typeof sample === 'object' && sample !== null && 'size' in sample && typeof sample.size === 'number');
    bytes += sample.size;
  }
  return bytes / messages;
}

function allocatedPerPublish(qos: number, script: string): number {
  const directory = mkdtempSync(join(tmpdir(), 'mqtt-gate-'));
  try {
    const output = execFileSync(process.execPath, [fileURLToPath(new URL(script, import.meta.url))], {
      encoding: 'utf8',
      timeout: 60_000,
      env: { ...process.env, MQTT_TEST_QOS: String(qos), MQTT_QOS0_HEAP_PROFILE: join(directory, 'publish.heapprofile') },
    });
    const result: unknown = JSON.parse(output);
    assert.ok(typeof result === 'object' && result !== null && 'sampledBytesPerPublish' in result);
    assert.ok(typeof result.sampledBytesPerPublish === 'number');
    return result.sampledBytesPerPublish;
  } finally {
    rmSync(directory, { recursive: true, force: true });
  }
}

const problems: string[] = [];
const lines = ['| QoS | Measurement | Client | Bare socket | Result | Limit |', '| --- | --- | ---: | ---: | ---: | ---: |'];
function check(qos: number, what: string, values: readonly [string, string], result: number, limit: number, least = false): void {
  const digits = limit < 100 ? 2 : 0;
  const bound = `${least ? 'at least' : 'at most'} ${limit.toFixed(digits)}`;
  lines.push(`| ${String(qos)} | ${what} | ${values.join(' | ')} | ${result.toFixed(digits)} | ${bound} |`);
  if (least ? result < limit : result > limit)
    problems.push(`QoS ${String(qos)}: ${what} is ${result.toFixed(digits)}, and the limit is ${bound}`);
}

for (const { qos, minimumThroughput, maximumP99, maximumBytes } of limits) {
  const rates: { client: number; socket: number }[] = [];
  const delays: { client: number; socket: number }[] = [];
  for (let pair = -1; pair < pairs; pair++) {
    const rate = { client: 0, socket: 0 };
    const delay = { client: 0, socket: 0 };
    for (const name of pair % 2 === 0 ? (['client', 'socket'] as const) : (['socket', 'client'] as const)) {
      const open = name === 'client' ? openClient : openSocket;
      const result = await run(open, qos, messages, burst);
      for (const failure of deliveryFailures(result)) problems.push(`QoS ${String(qos)} ${name}: ${failure}`);
      rate[name] = result.perSecond;
      delay[name] = await p99(open, qos);
    }
    // The first pair only warms up the code.
    if (pair < 0) continue;
    rates.push(rate);
    delays.push(delay);
  }
  const compare = (rows: readonly Readonly<{ client: number; socket: number }>[], digits: number) => ({
    values: [median(rows.map((row) => row.client)).toFixed(digits), median(rows.map((row) => row.socket)).toFixed(digits)] as const,
    ratio: median(rows.map(({ client, socket }) => client / socket)),
  });
  const rate = compare(rates, 0);
  const delay = compare(delays, 3);
  check(qos, 'messages per second', rate.values, rate.ratio, minimumThroughput, true);
  check(qos, 'p99 echo in ms', delay.values, delay.ratio, maximumP99);
  check(qos, 'sampled bytes per echo', ['', ''], await allocated(qos), maximumBytes);

  // A client that loses messages has to fail, whatever its rate is.
  const lossy = await run(openLossy, qos, messages, burst);
  const [loss] = deliveryFailures(lossy);
  assert.ok(loss !== undefined, 'The gate accepted a client that loses messages');
  const replacing = await run(openReplacing, qos, burst, burst);
  assert.equal(replacing.delivered, burst, 'The client that replaces a message has to deliver the right number');
  assert.ok(replacing.misplaced > 0, 'The gate accepted a client that replaces a message');
  lines.push(`| ${String(qos)} | client that loses messages, per second | ${lossy.perSecond.toFixed(0)} | | ${loss} | must fail |`);
}
for (const { qos, script, maximumBytes } of publishLimits)
  check(qos, 'sampled bytes per publish', ['', ''], allocatedPerPublish(qos, script), maximumBytes);

console.log(lines.join('\n') + `\n\nNode ${process.version}, ${String(pairs)} pairs per QoS.\n`);
for (const problem of problems) console.error(problem);
if (problems.length > 0) process.exitCode = 1;
