import assert from 'node:assert/strict';
import { once } from 'node:events';
import { connect, createServer, type AddressInfo, type Socket } from 'node:net';
import { pathToFileURL } from 'node:url';
import { isMainThread, parentPort, Worker, workerData } from 'node:worker_threads';
import { createTcpClient } from 'mqtt';

// How fast a client receives QoS 1 or QoS 2 over a slow link, for one Receive Maximum. A proxy in a worker thread holds
// each chunk for half of the round trip, and a publisher sends to the broker without that delay. Set
// `MQTT_TEST_MQTTJS` to the path of an installed MQTT.js entry to measure MQTT.js with the same Receive Maximum. The
// broker must queue every message, so its configuration needs `max_queued_messages 0`.
const brokerPort = Number(process.env['MQTT_TEST_PORT'] ?? 18882);
const roundTripMs = Number(process.env['MQTT_TEST_RTT_MS'] ?? 20);

/** Forward one direction and keep the order of the chunks. */
// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The function writes to `to` and ends it, so the read-only type that the rule accepts would be false.
function forward(from: Readonly<Socket>, to: Socket, delayMs: number): void {
  from.on('data', (chunk: string | Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
    setTimeout(() => {
      if (to.writable) to.write(chunk);
    }, delayMs);
  });
  from.on('close', () => {
    setTimeout(() => {
      to.destroy();
    }, delayMs);
  });
  from.on('error', () => {
    to.destroy();
  });
}

interface Receiver {
  readonly subscribe: (topic: string, qos: 1 | 2) => Promise<unknown>;
  readonly end: () => Promise<unknown>;
}

/** The part of MQTT.js that the comparison uses. */
interface UpstreamClient {
  on: (event: 'message', listener: (topic: string) => void) => unknown;
  subscribeAsync: (topic: string, options: Readonly<{ qos: number }>) => Promise<unknown>;
  endAsync: () => Promise<unknown>;
}
interface Upstream {
  connectAsync: (url: string, options: Readonly<Record<string, unknown>>) => Promise<UpstreamClient>;
}

function isUpstream(value: unknown): value is Upstream {
  return typeof value === 'object' && value !== null && 'connectAsync' in value && typeof value.connectAsync === 'function';
}

async function measure(): Promise<void> {
  const receiveMaximum = Number(process.env['MQTT_TEST_RECEIVE_MAXIMUM'] ?? 1);
  const qos = process.env['MQTT_TEST_QOS'] === '2' ? 2 : 1;
  const messages = Number(process.env['MQTT_TEST_ITERATIONS'] ?? Math.min(20_000, 60 * receiveMaximum));
  const upstreamPath = process.env['MQTT_TEST_MQTTJS'];
  const proxy = new Worker(new URL(import.meta.url), { workerData: { roundTripMs, brokerPort } });
  const announced: readonly unknown[] = await once(proxy, 'message');
  const port = announced[0];
  assert.ok(typeof port === 'number');

  const topic = `bench/window/${String(process.pid)}`;
  let received = 0;
  let ordered = true;
  const done = Promise.withResolvers<void>();
  const receive = (name: string): void => {
    if (name !== `${topic}/${String(received)}`) ordered = false;
    received++;
    if (received === messages) done.resolve();
  };
  const connectReceiver = async (): Promise<Receiver> => {
    if (upstreamPath !== undefined) {
      const loaded: unknown = await import(pathToFileURL(upstreamPath).href);
      const upstream: unknown = typeof loaded === 'object' && loaded !== null && 'default' in loaded ? loaded.default : loaded;
      assert.ok(isUpstream(upstream), 'MQTT_TEST_MQTTJS must name the entry of MQTT.js 5');
      const client = await upstream.connectAsync(`mqtt://127.0.0.1:${String(port)}`, {
        protocolVersion: 5,
        clientId: 'window-receiver',
        properties: { receiveMaximum },
      });
      client.on('message', receive);
      return {
        subscribe: async (filter, level) => client.subscribeAsync(filter, { qos: level }),
        end: async () => client.endAsync(),
      };
    }
    const handle = (message: Readonly<{ topic: string }>): void => {
      receive(message.topic);
    };
    const client = await createTcpClient({
      host: '127.0.0.1',
      port,
      clientId: 'window-receiver',
      receiveMaximum,
      onQosOneMessage: handle,
      onQosTwoMessage: handle,
    }).connect();
    return {
      subscribe: async (filter, level) => client.subscribe(filter, { qos: level }),
      end: async () => client.disconnect(),
    };
  };
  const receiver = await connectReceiver();
  await receiver.subscribe(`${topic}/#`, qos);
  const publisher = await createTcpClient({ host: '127.0.0.1', port: brokerPort, clientId: 'window-publisher' }).connect();
  const cpu = process.cpuUsage();
  const start = performance.now();
  for (let index = 0; index < messages; index += 32) {
    const batch = Math.min(32, messages - index);
    await Promise.all(
      Array.from({ length: batch }, async (_, offset) =>
        publisher.publish(`${topic}/${String(index + offset)}`, 'x'.repeat(64), { qos }),
      ),
    );
  }
  await done.promise;
  const seconds = (performance.now() - start) / 1000;
  const used = process.cpuUsage(cpu);
  assert.ok(ordered, 'The client delivered the messages out of order');
  console.log(
    JSON.stringify({
      client: upstreamPath === undefined ? 'mqtt' : 'MQTT.js',
      qos,
      receiveMaximum,
      roundTripMs,
      messages,
      messagesPerSecond: Math.round(messages / seconds),
      cpuMicrosecondsPerMessage: Math.round((used.user + used.system) / messages),
    }),
  );
  await receiver.end();
  await publisher.disconnect();
  await proxy.terminate();
}

if (isMainThread) await measure();
else {
  const settings: unknown = workerData;
  assert.ok(typeof settings === 'object' && settings !== null && 'roundTripMs' in settings && 'brokerPort' in settings);
  const delayMs = Number(settings.roundTripMs) / 2;
  const target = Number(settings.brokerPort);
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `forward` writes to `client` and ends it, so the read-only type that the rule accepts would be false.
  const server = createServer({ noDelay: true }, (client) => {
    const broker = connect({ host: '127.0.0.1', port: target, noDelay: true });
    forward(client, broker, delayMs);
    forward(broker, client, delayMs);
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address: AddressInfo | string | null = server.address();
  assert.ok(typeof address === 'object' && address !== null);
  parentPort?.postMessage(address.port);
}
