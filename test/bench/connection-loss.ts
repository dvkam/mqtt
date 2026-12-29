import assert from 'node:assert/strict';
import { once } from 'node:events';
import { connect, createServer, type AddressInfo, type Socket } from 'node:net';
import { setTimeout as sleep } from 'node:timers/promises';
import { createReconnectingClient, createTcpClient, isMqttError } from 'mqtt';
import { random } from '../experiments/random.ts';

// What two resumed sessions deliver while their connections break several times a second. One client publishes at QoS 1
// and 2, the other receives, and a relay between them and the broker cuts connections at random times and in the middle
// of a packet. The run fails when an acknowledged message is missing, a message overtakes another one of its QoS, or a
// publish never settles. It only counts QoS 2 messages that arrive twice, because brokers repeat them too
// (docs/qos2.md). MQTT_TEST_BACKLOG limits the messages that the receiver is behind.
const brokerPort = Number(process.env['MQTT_TEST_PORT'] ?? 18882);
const publishingMs = Number(process.env['MQTT_TEST_DURATION_MS'] ?? 20_000);
const seed = Number(process.env['MQTT_TEST_SEED'] ?? 1);
const backlog = Number(process.env['MQTT_TEST_BACKLOG'] ?? 2000);
const catchUpMs = 60_000;
const run = `loss-${String(process.pid)}`;
const next = random(seed);
const levels = [1, 2] as const;

/** Forwards connections to the broker and cuts them at random until `settle`. */
class BreakingLink {
  cuts = 0;
  private breaks = true;
  private readonly pairs = new Set<readonly [Socket, Socket]>();
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The link writes to and ends `client`, so the read-only type that the rule accepts would be false.
  private readonly server = createServer({ noDelay: true }, (client) => {
    const broker = connect({ host: '127.0.0.1', port: brokerPort, noDelay: true });
    const pair = [client, broker] as const;
    this.pairs.add(pair);
    this.forward(client, broker);
    this.forward(broker, client);
    for (const socket of pair) {
      socket.on('error', () => {});
      socket.on('close', () => {
        this.pairs.delete(pair);
        client.destroy();
        broker.destroy();
      });
    }
  });
  private readonly timer = setInterval(() => {
    if (next() < 0.3) for (const [client] of this.pairs) this.cut(client);
  }, 100);

  async listen(): Promise<number> {
    this.server.listen(0, '127.0.0.1');
    await once(this.server, 'listening');
    const address: AddressInfo | string | null = this.server.address();
    assert.ok(typeof address === 'object' && address !== null);
    return address.port;
  }

  settle(): void {
    this.breaks = false;
    clearInterval(this.timer);
  }

  close(): void {
    this.server.close();
  }

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The link destroys `socket`, so the read-only type that the rule accepts would be false.
  private cut(socket: Socket): void {
    this.cuts++;
    socket.destroy();
  }

  /** Every second direction ends after a random number of bytes, which can split a packet. */
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The link pauses `from` and writes to `to`, so the read-only types that the rule accepts would be false.
  private forward(from: Socket, to: Socket): void {
    let left = next() < 0.5 ? Infinity : 200 + Math.floor(next() * 60_000);
    from.on('data', (chunk: Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
      if (this.breaks && chunk.length >= left) {
        from.pause();
        to.write(chunk.subarray(0, left), () => {
          this.cut(from);
        });
        return;
      }
      left -= chunk.length;
      if (to.write(chunk)) return;
      from.pause();
      to.once('drain', () => {
        from.resume();
      });
    });
  }
}

/** What happened to the messages of one QoS, by message number. */
class Ledger {
  readonly acknowledged = new Set<number>();
  readonly arrivals = new Map<number, number>();
  overtaken = 0;
  private newest = -1;

  arrive(message: number): void {
    const before = this.arrivals.get(message) ?? 0;
    this.arrivals.set(message, before + 1);
    if (before > 0) return;
    if (message < this.newest) this.overtaken++;
    this.newest = message;
  }

  get missing(): number {
    return [...this.acknowledged].filter((message) => !this.arrivals.has(message)).length;
  }

  get repeated(): number {
    return [...this.arrivals.values()].filter((count) => count > 1).length;
  }
}

const link = new BreakingLink();
const port = await link.listen();
const ledgers = { 1: new Ledger(), 2: new Ledger() } as const;
const options = { host: '127.0.0.1', port, sessionExpiryInterval: 600, timeoutMs: 1000 } as const;
const reconnecting = { resume: true, initialDelayMs: 5, maxDelayMs: 40 } as const;
const receiver = createReconnectingClient(
  createTcpClient,
  {
    ...options,
    clientId: `${run}-receiver`,
    async onMessage({ payload }: Readonly<{ payload: Readonly<{ readUInt32BE: (offset: number) => number }> }>) {
      if (next() < 0.05) await sleep(2);
      ledgers[payload.readUInt32BE(0) === 1 ? 1 : 2].arrive(payload.readUInt32BE(4));
    },
  },
  { ...reconnecting, subscriptions: [{ topic: `${run}/#`, qos: 2 }] },
);
const publisher = createReconnectingClient(createTcpClient, { ...options, clientId: `${run}-publisher` }, reconnecting);
await receiver.session();

let offered = 0;
let pending = 0;
const failures: Record<string, number> = {};
const publish = async (session: Readonly<Awaited<ReturnType<typeof publisher.session>>>): Promise<void> => {
  const qos = next() < 0.5 ? 1 : 2;
  const message = offered++;
  const payload = Buffer.alloc(8 + Math.floor(next() * 900));
  payload.writeUInt32BE(qos, 0);
  payload.writeUInt32BE(message, 4);
  pending++;
  try {
    await session.publish(`${run}/${String(qos)}`, payload, { qos });
    ledgers[qos].acknowledged.add(message);
  } catch (error) {
    const code = isMqttError(error) ? error.code : error instanceof Error && 'code' in error ? String(error.code) : 'other';
    failures[code] = (failures[code] ?? 0) + 1;
  }
  pending--;
};
const behind = (): number => levels.reduce((sum, qos) => sum + ledgers[qos].acknowledged.size - ledgers[qos].arrivals.size, 0);

const end = performance.now() + publishingMs;
while (performance.now() < end) {
  const session = await publisher.session();
  if (pending < 30 && behind() < backlog) for (let burst = next() * 20; burst > 0; burst--) void publish(session);
  await sleep(next() < 0.05 ? 3 : 0);
}

link.settle();
const limit = performance.now() + catchUpMs;
const missing = (): number => ledgers[1].missing + ledgers[2].missing;
while ((pending > 0 || missing() > 0) && performance.now() < limit) await sleep(200);
// A repeat can still follow the last missing message.
await sleep(500);
console.log(
  JSON.stringify({
    seed,
    offered,
    cuts: link.cuts,
    pending,
    failures,
    qos: Object.fromEntries(
      levels.map((qos) => {
        const { acknowledged, missing: lost, repeated, overtaken } = ledgers[qos];
        return [qos, { acknowledged: acknowledged.size, missing: lost, repeated, overtaken }];
      }),
    ),
  }),
);
await publisher.disconnect();
await receiver.disconnect();
link.close();
assert.equal(pending, 0, 'Every publish settles');
assert.equal(missing(), 0, 'Every acknowledged message arrives');
assert.equal(ledgers[1].overtaken + ledgers[2].overtaken, 0, 'The messages of one QoS keep their order');
