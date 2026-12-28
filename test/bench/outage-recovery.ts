import assert from 'node:assert/strict';
import { once } from 'node:events';
import { connect, createServer, type AddressInfo, type Socket } from 'node:net';
import { pathToFileURL } from 'node:url';
import { createReconnectingClient, createTcpClient, isMqttError, type ReadonlyBytes } from 'mqtt';

// What an outage of the link costs an application that publishes readings at QoS 1. The link works for 2 seconds, fails
// for MQTT_TEST_OUTAGE_MS and works again. With the outage `cut` every connection drops and new ones are refused. With
// `silent` nothing closes and no byte passes. MQTT_TEST_TUNED=1 sets the options for an application that expects
// outages. MQTT_TEST_MQTTJS names the entry of an installed MQTT.js to measure it instead.
const brokerPort = Number(process.env['MQTT_TEST_PORT'] ?? 18882);
const outageMs = Number(process.env['MQTT_TEST_OUTAGE_MS'] ?? 5000);
const outage = process.env['MQTT_TEST_OUTAGE'] ?? 'cut';
const isTuned = process.env['MQTT_TEST_TUNED'] === '1';
const upstreamPath = process.env['MQTT_TEST_MQTTJS'];
const intervalMs = 5;
const workingMs = 2000;
const limitMs = 60_000;
const clientId = `outage-${String(process.pid)}`;
const topic = `bench/${clientId}`;

interface Gateway {
  /** Settles once the broker acknowledged the reading. */
  readonly publish: (payload: ReadonlyBytes) => Promise<unknown>;
  readonly end: () => Promise<unknown>;
}

/** The part of MQTT.js that the comparison uses. */
interface UpstreamClient {
  on: (event: 'error' | 'connect', listener: () => void) => unknown;
  readonly stream: { setNoDelay: (enable: boolean) => unknown };
  publishAsync: (topic: string, payload: ReadonlyBytes, options: Readonly<{ qos: number }>) => Promise<unknown>;
  endAsync: (force: boolean) => Promise<unknown>;
}
interface Upstream {
  connectAsync: (url: string, options: Readonly<Record<string, unknown>>) => Promise<UpstreamClient>;
}

function isUpstream(value: unknown): value is Upstream {
  return typeof value === 'object' && value !== null && 'connectAsync' in value && typeof value.connectAsync === 'function';
}

/** MQTT.js keeps the readings of an outage in its own queue and sends them after it reconnects. */
async function openUpstream(path: string, port: number): Promise<Gateway> {
  const loaded: unknown = await import(pathToFileURL(path).href);
  const upstream: unknown = typeof loaded === 'object' && loaded !== null && 'default' in loaded ? loaded.default : loaded;
  assert.ok(isUpstream(upstream), 'MQTT_TEST_MQTTJS must name the entry of MQTT.js 5');
  const client = await upstream.connectAsync(`mqtt://127.0.0.1:${String(port)}`, { protocolVersion: 5, clientId });
  client.on('error', () => {});
  client.on('connect', () => {
    client.stream.setNoDelay(true);
  });
  client.stream.setNoDelay(true);
  return {
    publish: async (payload) => client.publishAsync(topic, payload, { qos: 1 }),
    end: async () => client.endAsync(true),
  };
}

/** The application keeps the reading and publishes it again on the next session, as docs/migrate-from-mqttjs.md shows. */
async function openThis(port: number): Promise<Gateway> {
  const client = createReconnectingClient(
    createTcpClient,
    { host: '127.0.0.1', port, clientId, ...(isTuned ? { maxWaitingPublishes: 4096 } : {}) },
    isTuned ? { maxDelayMs: 1000, maxAttempts: Infinity } : {},
  );
  await client.session();
  return {
    publish: async (payload) => {
      for (;;) {
        const session = await client.session();
        try {
          await session.publish(topic, payload, { qos: 1, wait: true });
          return;
        } catch (error) {
          if (isMqttError(error) && !error.fatal) throw error;
        }
      }
    },
    end: async () => client.disconnect(),
  };
}

async function sleep(milliseconds: number): Promise<void> {
  await new Promise<void>((resolve) => {
    setTimeout(resolve, milliseconds);
  });
}

/** Forwards every connection to the broker while the link works. */
class Link {
  private works = true;
  private readonly pairs = new Set<readonly [Socket, Socket]>();
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The link pauses and ends `client`, so the read-only type that the rule accepts would be false.
  private readonly server = createServer({ noDelay: true }, (client) => {
    if (!this.works && outage === 'cut') {
      client.destroy();
      return;
    }
    const broker = connect({ host: '127.0.0.1', port: brokerPort, noDelay: true });
    const pair = [client, broker] as const;
    this.pairs.add(pair);
    client.on('data', (chunk: string | Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
      broker.write(chunk);
    });
    broker.on('data', (chunk: string | Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
      client.write(chunk);
    });
    if (!this.works) for (const socket of pair) socket.pause();
    for (const socket of pair) {
      socket.on('error', () => {});
      socket.on('close', () => {
        this.pairs.delete(pair);
        client.destroy();
        broker.destroy();
      });
    }
  });

  async listen(): Promise<number> {
    this.server.listen(0, '127.0.0.1');
    await once(this.server, 'listening');
    const address: AddressInfo | string | null = this.server.address();
    assert.ok(typeof address === 'object' && address !== null);
    return address.port;
  }

  fail(): void {
    this.works = false;
    for (const pair of this.pairs)
      for (const socket of pair)
        if (outage === 'cut') socket.destroy();
        else socket.pause();
  }

  repair(): void {
    this.works = true;
    for (const pair of this.pairs) for (const socket of pair) socket.resume();
  }
}

assert.ok(outage === 'cut' || outage === 'silent', 'MQTT_TEST_OUTAGE must be cut or silent');
const link = new Link();
const port = await link.listen();
const arrivals = new Map<number, number>();
let duplicates = 0;
let late = 0;
let newest = -1;
const observer = await createTcpClient({
  host: '127.0.0.1',
  port: brokerPort,
  clientId: clientId + '-observer',
  receiveMaximum: 1000,
  onQosOneMessage({ payload }: Readonly<{ payload: Readonly<{ readUInt32BE: (offset: number) => number }> }>) {
    const reading = payload.readUInt32BE(0);
    if (arrivals.has(reading)) {
      duplicates++;
      return;
    }
    arrivals.set(reading, performance.now());
    if (reading < newest) late++;
    newest = Math.max(newest, reading);
  },
}).connect();
await observer.subscribe(topic, { qos: 1 });
const gateway = await (upstreamPath === undefined ? openThis(port) : openUpstream(upstreamPath, port));

let offered = 0;
let acknowledged = 0;
let failed = 0;
/** The readings without an outcome, oldest first. */
const open = new Set<number>();
const publish = async (): Promise<void> => {
  const payload = Buffer.alloc(200);
  const reading = offered++;
  payload.writeUInt32BE(reading, 0);
  open.add(reading);
  try {
    await gateway.publish(payload);
    acknowledged++;
  } catch {
    failed++;
  }
  open.delete(reading);
};
const started = performance.now();
let repairedAt = Infinity;
let offeredBefore = Infinity;
let caughtUpMs: number | undefined;
let isDown = false;
/** Whether the client acknowledged or refused every reading from before the repair. */
const caughtUp = (): boolean => {
  const [oldest = Infinity] = open;
  return repairedAt !== Infinity && oldest >= offeredBefore;
};
for (let elapsed = 0; elapsed < limitMs; elapsed = performance.now() - started) {
  while (offered * intervalMs < elapsed) void publish();
  if (!isDown && elapsed >= workingMs) {
    isDown = true;
    link.fail();
  }
  if (repairedAt === Infinity && elapsed >= workingMs + outageMs) {
    offeredBefore = offered;
    repairedAt = performance.now();
    link.repair();
  }
  if (caughtUp()) {
    caughtUpMs = Math.round(performance.now() - repairedAt);
    break;
  }
  await sleep(1);
}
// The readings of the last moments need a round trip more.
for (const end = performance.now() + 2000; acknowledged + failed < offered && performance.now() < end;) await sleep(5);
await sleep(300);
const firstAfter = Math.min(...[...arrivals.values()].filter((time) => time >= repairedAt));
const missing = offered - arrivals.size;
console.log(
  JSON.stringify({
    client: upstreamPath === undefined ? 'mqtt' : 'MQTT.js',
    outage,
    outageMs,
    ...(upstreamPath === undefined ? { isTuned } : {}),
    offered,
    acknowledged,
    failed,
    missing,
    duplicates,
    late,
    firstMs: Number.isFinite(firstAfter) ? Math.round(firstAfter - repairedAt) : null,
    caughtUpMs: caughtUpMs ?? null,
  }),
);
await Promise.race([gateway.end().catch(() => {}), sleep(1000)]);
await observer.disconnect();
process.exit(0);
