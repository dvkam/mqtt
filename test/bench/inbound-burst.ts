import assert from 'node:assert/strict';
import { createServer } from 'node:net';
import { pathToFileURL } from 'node:url';
import { createTcpClient } from 'durable-mqtt';
import { encodePacket, PacketDecoder } from 'durable-mqtt/codec';

// The CPU time of receiving QoS 1 messages that arrive in bursts. `inbound-burst.ts peer` starts a peer that writes each
// burst at once and waits for its PUBACKs. Mosquitto writes each message on its own, which hides what a client saves. Run
// the file without an argument for the receiver, in its own process, so that no work of the peer counts. Set
// `MQTT_TEST_MQTTJS` to the path of an installed MQTT.js entry to measure MQTT.js.
const port = Number(process.env['MQTT_TEST_PORT'] ?? 18884);
const burst = Number(process.env['MQTT_TEST_BURST'] ?? 32);
const messages = Number(process.env['MQTT_TEST_ITERATIONS'] ?? 96_000);
const waits = process.env['MQTT_TEST_HANDLER'] === 'async';
const topic = 'bench/burst';
const payloadBytes = 64;

function serve(): void {
  createServer({ noDelay: true }, (socket) => {
    const decoder = new PacketDecoder();
    let wanted = 0;
    let acknowledged = 0;
    let sent = 0;
    const send = (): void => {
      const packets = Array.from({ length: burst }, (_, index) => {
        const payload = Buffer.alloc(payloadBytes);
        payload.writeUInt32BE(sent + index);
        return encodePacket({ cmd: 'publish', topic, payload, qos: 1, messageId: ((sent + index) % 60_000) + 1 });
      });
      sent += burst;
      socket.write(Buffer.concat(packets));
    };
    socket.on('error', () => {
      socket.destroy();
    });
    socket.on('data', (chunk: Readonly<Buffer<Readonly<ArrayBufferLike>>>) => {
      for (const packet of decoder.push(chunk)) {
        if (packet.cmd === 'connect') socket.write(encodePacket({ cmd: 'connack', sessionPresent: false, reasonCode: 0 }));
        else if (packet.cmd === 'subscribe')
          socket.write(encodePacket({ cmd: 'suback', messageId: packet.messageId, granted: [1] }));
        else if (packet.cmd === 'publish') {
          // The receiver says how many messages it wants.
          wanted = Number(Buffer.from(packet.payload).toString());
          send();
        } else if (packet.cmd === 'puback' && ++acknowledged === sent && sent < wanted) send();
      }
    });
  }).listen(port, '127.0.0.1');
}

/** The part of MQTT.js that the comparison uses. */
interface UpstreamClient {
  stream: { setNoDelay: (on: boolean) => unknown };
  on: (event: 'message', listener: (topic: string, payload: Readonly<Buffer<Readonly<ArrayBufferLike>>>) => void) => unknown;
  subscribeAsync: (topic: string, options: Readonly<{ qos: number }>) => Promise<unknown>;
  publishAsync: (topic: string, payload: string) => Promise<unknown>;
}
interface Upstream {
  connectAsync: (url: string, options: Readonly<Record<string, unknown>>) => Promise<UpstreamClient>;
}

function isUpstream(value: unknown): value is Upstream {
  return typeof value === 'object' && value !== null && 'connectAsync' in value && typeof value.connectAsync === 'function';
}

async function receive(): Promise<void> {
  const upstreamPath = process.env['MQTT_TEST_MQTTJS'];
  let received = 0;
  const done = Promise.withResolvers<void>();
  const take = (payload: Readonly<Buffer<Readonly<ArrayBufferLike>>>): void => {
    assert.equal(payload.readUInt32BE(), received);
    received++;
    if (received === messages) done.resolve();
  };
  const takeLater = async (payload: Readonly<Buffer<Readonly<ArrayBufferLike>>>): Promise<void> => {
    await Promise.resolve();
    take(payload);
  };
  const connect = async (): Promise<(count: string) => Promise<unknown>> => {
    if (upstreamPath !== undefined) {
      const loaded: unknown = await import(pathToFileURL(upstreamPath).href);
      const upstream: unknown = typeof loaded === 'object' && loaded !== null && 'default' in loaded ? loaded.default : loaded;
      assert.ok(isUpstream(upstream), 'MQTT_TEST_MQTTJS must name the entry of MQTT.js 5');
      const client = await upstream.connectAsync(`mqtt://127.0.0.1:${String(port)}`, {
        protocolVersion: 5,
        clientId: 'burst-receiver',
        properties: { receiveMaximum: burst },
      });
      // MQTT.js leaves Nagle's algorithm on, which would hold back its PUBACKs until the peer's TCP answers.
      client.stream.setNoDelay(true);
      client.on('message', (_, payload) => {
        if (waits) void takeLater(payload);
        else take(payload);
      });
      await client.subscribeAsync(topic, { qos: 1 });
      return async (count) => client.publishAsync('start', count);
    }
    const session = await createTcpClient({
      host: '127.0.0.1',
      port,
      clientId: 'burst-receiver',
      receiveMaximum: burst,
      onMessage: waits
        ? async ({ payload }) => takeLater(payload)
        : ({ payload }) => {
            take(payload);
          },
    }).connect();
    await session.subscribe(topic, { qos: 1 });
    return async (count) => session.publish('start', count);
  };
  const start = await connect();
  const cpu = process.cpuUsage();
  const began = performance.now();
  await start(String(messages));
  await done.promise;
  const seconds = (performance.now() - began) / 1000;
  const used = process.cpuUsage(cpu);
  console.log(
    JSON.stringify({
      client: upstreamPath === undefined ? 'durable-mqtt' : 'MQTT.js',
      burst,
      handler: waits ? 'async' : 'sync',
      messages,
      messagesPerSecond: Math.round(messages / seconds),
      cpuMicrosecondsPerMessage: Number(((used.user + used.system) / messages).toFixed(1)),
    }),
  );
  // The peer waits for more PUBACKs on an open connection, so nothing would end this process.
  process.exit();
}

if (process.argv[2] === 'peer') serve();
else await receive();
