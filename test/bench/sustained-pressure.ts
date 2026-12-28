import assert from 'node:assert/strict';
import { once } from 'node:events';
import { connect, createServer, type AddressInfo, type Socket } from 'node:net';
import { pathToFileURL } from 'node:url';
import { isMainThread, parentPort, Worker, workerData } from 'node:worker_threads';
import { createTcpClient, isMqttError, type ReadonlyBytes } from 'mqtt';

// How much memory a client holds while its peer is slower than the application, and whether every call settles.
// `link` publishes 10 MiB per second over a link of 2 MiB per second. `reader` receives a flood with a slow handler.
// `cut` fills a link that stopped and then drops it, 30 times. Needs `node --expose-gc`. Set `MQTT_TEST_MQTTJS` to the
// path of an installed MQTT.js entry to measure MQTT.js. The broker must queue every message, so its configuration needs
// `max_queued_messages 0`.
const brokerPort = Number(process.env['MQTT_TEST_PORT'] ?? 18882);
const seconds = Number(process.env['MQTT_TEST_SECONDS'] ?? 5);
const scenario = process.env['MQTT_TEST_SCENARIO'] ?? 'link';
const qos = process.env['MQTT_TEST_QOS'] === '1' ? 1 : 0;
const wait = process.env['MQTT_TEST_WAIT'] === '1';
const upstreamPath = process.env['MQTT_TEST_MQTTJS'];
const payloadBytes = 1024;
const linkBytesPerSecond = 2 * 1024 * 1024;
const offeredPerSecond = 10_240;

interface Peer {
  readonly publish: (topic: string, payload: ReadonlyBytes) => Promise<unknown>;
  readonly subscribe: (topic: string) => Promise<unknown>;
  readonly ping?: () => Promise<unknown>;
  readonly end: () => Promise<unknown>;
}
type Handler = () => Promise<void>;
type Relay = Readonly<Pick<Worker, 'postMessage'>>;

/** The part of MQTT.js that the comparison uses. */
interface UpstreamClient {
  handleMessage: (packet: unknown, done: () => void) => void;
  readonly stream: { setNoDelay: (enable: boolean) => unknown };
  on: (event: 'error', listener: () => void) => unknown;
  publishAsync: (topic: string, payload: ReadonlyBytes, options: Readonly<{ qos: number }>) => Promise<unknown>;
  subscribeAsync: (topic: string, options: Readonly<{ qos: number }>) => Promise<unknown>;
  endAsync: (force: boolean) => Promise<unknown>;
}
interface Upstream {
  connectAsync: (url: string, options: Readonly<Record<string, unknown>>) => Promise<UpstreamClient>;
}

function isUpstream(value: unknown): value is Upstream {
  return typeof value === 'object' && value !== null && 'connectAsync' in value && typeof value.connectAsync === 'function';
}

async function openUpstream(path: string, port: number, handler: Handler | undefined): Promise<Peer> {
  const loaded: unknown = await import(pathToFileURL(path).href);
  const upstream: unknown = typeof loaded === 'object' && loaded !== null && 'default' in loaded ? loaded.default : loaded;
  assert.ok(isUpstream(upstream), 'MQTT_TEST_MQTTJS must name the entry of MQTT.js 5');
  const client = await upstream.connectAsync(`mqtt://127.0.0.1:${String(port)}`, {
    protocolVersion: 5,
    clientId: 'pressure-client',
    reconnectPeriod: 0,
    properties: { receiveMaximum: 16 },
  });
  client.on('error', () => {});
  client.stream.setNoDelay(true);
  if (handler !== undefined)
    client.handleMessage = (_packet, done) => {
      void handler().then(done);
    };
  return {
    publish: async (topic, payload) => client.publishAsync(topic, payload, { qos }),
    subscribe: async (topic) => client.subscribeAsync(topic, { qos }),
    end: async () => client.endAsync(true),
  };
}

async function open(port: number, handler?: Handler): Promise<Peer> {
  if (upstreamPath !== undefined) return openUpstream(upstreamPath, port, handler);
  const client = await createTcpClient({
    host: '127.0.0.1',
    port,
    clientId: 'pressure-client',
    receiveMaximum: 16,
    timeoutMs: 60_000,
    onMessage() {
      void handler?.();
    },
    async onQosOneMessage() {
      await handler?.();
    },
  }).connect();
  return {
    publish: async (topic, payload) => client.publish(topic, payload, { qos, wait }),
    subscribe: async (topic) => client.subscribe(topic, { qos }),
    ping: async () => client.ping(),
    end: async () => client.disconnect(),
  };
}

async function sleep(milliseconds: number): Promise<void> {
  await new Promise<void>((resolve) => {
    setTimeout(resolve, milliseconds);
  });
}

/** The live heap and buffers of this thread in bytes. The relay has its own heap. */
function liveBytes(): number {
  assert.ok(globalThis.gc !== undefined, 'Run with --expose-gc');
  // The first call can finish a cycle that marked objects before they became garbage. The second one frees those.
  globalThis.gc();
  globalThis.gc();
  const { heapUsed, arrayBuffers } = process.memoryUsage();
  return heapUsed + arrayBuffers;
}

function mebibytes(bytes: number): number {
  return Number((bytes / 1024 / 1024).toFixed(1));
}

/** Counts how calls settle. `open` stays above zero when a call never does. */
class Ledger {
  open = 0;
  peakOpen = 0;
  readonly outcomes: Record<string, number> = {};

  async run(call: () => Promise<unknown>): Promise<void> {
    this.open++;
    this.peakOpen = Math.max(this.peakOpen, this.open);
    let outcome = 'sent';
    try {
      await call();
    } catch (error) {
      outcome = isMqttError(error) ? error.code : 'socket error';
    }
    this.open--;
    this.outcomes[outcome] = (this.outcomes[outcome] ?? 0) + 1;
  }

  /** Wait until every call settled. MQTT.js can leave calls open, so its result counts them instead of failing. */
  async empty(limitMs: number): Promise<void> {
    const end = performance.now() + limitMs;
    while (this.open > 0 && performance.now() < end) await sleep(5);
    if (upstreamPath === undefined) assert.equal(this.open, 0, 'Some calls did not settle');
  }
}

const topic = `bench/pressure/${String(process.pid)}`;
const freshPayload = (): Buffer => Buffer.allocUnsafeSlow(payloadBytes).fill(97);

async function pressLink(relay: Relay, port: number) {
  let received = 0;
  const count = (): void => {
    received++;
  };
  const observer = await createTcpClient({
    host: '127.0.0.1',
    port: brokerPort,
    clientId: 'pressure-observer',
    receiveMaximum: 1000,
    onMessage: count,
    onQosOneMessage: count,
  }).connect();
  await observer.subscribe(topic, { qos });
  relay.postMessage({ bytesPerSecond: linkBytesPerSecond });
  const client = await open(port);
  for (let index = 0; index < 200; index++) await client.publish(topic + '/warm', freshPayload());
  const before = liveBytes();
  const ledger = new Ledger();
  const pings: number[] = [];
  let peak = 0;
  let offered = 0;
  let nextSample = 0;
  const control = { pinging: false };
  const ping = async (send: () => Promise<unknown>): Promise<void> => {
    control.pinging = true;
    const started = performance.now();
    await send();
    pings.push(performance.now() - started);
    control.pinging = false;
  };
  const started = performance.now();
  for (let elapsed = 0; elapsed < seconds * 1000; elapsed = performance.now() - started) {
    for (; offered < (elapsed / 1000) * offeredPerSecond; offered++)
      void ledger.run(async () => client.publish(topic, freshPayload()));
    if (elapsed >= nextSample) {
      nextSample = elapsed + 500;
      peak = Math.max(peak, liveBytes() - before);
      if (client.ping !== undefined && !control.pinging) void ping(client.ping);
    }
    await sleep(5);
  }
  relay.postMessage({ bytesPerSecond: 0 });
  const released = performance.now();
  await ledger.empty(30_000);
  const drainMs = Math.round(performance.now() - released);
  for (let seen = -1; seen !== received;) {
    seen = received;
    await sleep(700);
  }
  if (qos === 1) assert.equal(received, ledger.outcomes['sent'], 'The broker lost an acknowledged publication');
  const keptMiB = mebibytes(liveBytes() - before);
  await client.end();
  await observer.disconnect();
  const { peakOpen, outcomes } = ledger;
  const slowestPingMs = pings.length === 0 ? undefined : Math.round(Math.max(...pings));
  return { offered, outcomes, received, peakOpen, peakMiB: mebibytes(peak), keptMiB, drainMs, slowestPingMs };
}

async function slowReader(port: number) {
  let handled = 0;
  const reader = await open(port, async () => {
    if (qos === 1) await sleep(1);
    else for (const end = performance.now() + 0.5; performance.now() < end;);
    handled++;
  });
  await reader.subscribe(topic);
  const flood = new Worker(new URL(import.meta.url), { workerData: { flood: topic } });
  const before = liveBytes();
  let peak = 0;
  for (const end = performance.now() + seconds * 1000; performance.now() < end;) {
    peak = Math.max(peak, liveBytes() - before);
    await sleep(300);
  }
  await flood.terminate();
  // The reader can still have a long queue of its own, so the end of the process ends its connection.
  return { handled, peakMiB: mebibytes(peak) };
}

async function cutLink(relay: Relay, port: number) {
  const ledger = new Ledger();
  // The first connection loads the client and compiles its write path, which is not what a cut leaves behind.
  const warm = await open(port);
  for (let index = 0; index < 200; index++) await warm.publish(topic + '/warm', freshPayload());
  await warm.end();
  const before = liveBytes();
  for (let cycle = 0; cycle < 30; cycle++) {
    relay.postMessage({ bytesPerSecond: 0 });
    const client = await open(port);
    relay.postMessage({ bytesPerSecond: 1 });
    // The socket buffers of the system take several megabytes before a write waits.
    const payload = Buffer.alloc(qos === 0 ? 16 * payloadBytes : payloadBytes);
    for (let index = 0; index < 8000; index++) {
      void ledger.run(async () => client.publish(topic, payload));
      if (index % 32 === 0) await sleep(0);
    }
    relay.postMessage({ cut: true });
    if (upstreamPath !== undefined) {
      await sleep(50);
      await client.end();
    }
    if (upstreamPath === undefined) await ledger.empty(5000);
  }
  await sleep(200);
  return { cycles: 30, outcomes: ledger.outcomes, unsettled: ledger.open, keptMiB: mebibytes(liveBytes() - before) };
}

async function measure(): Promise<void> {
  const relay = new Worker(new URL(import.meta.url), { workerData: {} });
  const announced: readonly unknown[] = await once(relay, 'message');
  const port = announced[0];
  assert.ok(typeof port === 'number');
  const scenarios = {
    link: async () => pressLink(relay, port),
    reader: async () => slowReader(port),
    cut: async () => cutLink(relay, port),
  };
  assert.ok(scenario === 'link' || scenario === 'reader' || scenario === 'cut', 'MQTT_TEST_SCENARIO must be link, reader or cut');
  const result = await scenarios[scenario]();
  console.log(JSON.stringify({ client: upstreamPath === undefined ? 'mqtt' : 'MQTT.js', scenario, qos, wait, ...result }));
  process.exit(0);
}

/** Publish as fast as the broker acknowledges, until the main thread ends this worker. */
async function flood(target: string): Promise<void> {
  const client = await createTcpClient({ host: '127.0.0.1', port: brokerPort, clientId: 'pressure-flood' }).connect();
  const payload = freshPayload();
  await Promise.all(
    Array.from({ length: 32 }, async () => {
      for (;;) await client.publish(target, payload, { qos });
    }),
  );
}

/** Forward every connection to the broker, and what the client sends at no more than the present rate. */
async function relay(): Promise<void> {
  const clients = new Set<Socket>();
  let bytesPerSecond = 0;
  parentPort?.on('message', (message: Readonly<{ bytesPerSecond?: number; cut?: boolean }>) => {
    bytesPerSecond = message.bytesPerSecond ?? bytesPerSecond;
    if (message.cut === true) for (const client of clients) client.destroy();
  });
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The relay writes to `client`, pauses it and ends it, so the read-only type that the rule accepts would be false.
  const server = createServer({ noDelay: true }, (client) => {
    const broker = connect({ host: '127.0.0.1', port: brokerPort, noDelay: true });
    clients.add(client);
    client.on('data', (chunk: string | Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
      broker.write(chunk);
      if (bytesPerSecond === 0) return;
      client.pause();
      setTimeout(
        () => {
          client.resume();
        },
        (chunk.length / bytesPerSecond) * 1000,
      );
    });
    broker.pipe(client);
    client.on('close', () => {
      clients.delete(client);
      broker.destroy();
    });
    broker.on('close', () => {
      client.destroy();
    });
    client.on('error', () => {});
    broker.on('error', () => {});
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address: AddressInfo | string | null = server.address();
  assert.ok(typeof address === 'object' && address !== null);
  parentPort?.postMessage(address.port);
}

if (isMainThread) await measure();
else {
  const settings: unknown = workerData;
  if (typeof settings === 'object' && settings !== null && 'flood' in settings) await flood(String(settings.flood));
  else await relay();
}
