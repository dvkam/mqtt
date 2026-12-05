import { createTcpClient } from 'mqtt';

let receive: ((payload: string) => void) | undefined;
const client = await createTcpClient({
  host: process.env['MQTT_HOST'] ?? '127.0.0.1',
  port: Number(process.env['MQTT_PORT'] ?? 1883),
  clientId: 'mqtt-typescript-example',
  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `packet` is typed `PublishMessage<Buffer>`, and the published package exports no name for that type, so the accepted type would be a hand-written copy of it. The deep read-only type in `src/util/bytes.ts` is not part of the published package, which is all this file imports. `PublishMessage` is declared in `src/messageProperties.ts`.
  onMessage(packet) {
    receive?.(packet.payload.toString());
  },
})
  .connect()
  .catch(() => {
    throw new Error('MQTT connection failed. Check the broker host, port, and access.');
  });

let timer: ReturnType<typeof setTimeout> | undefined;
try {
  await client.subscribe('example/echo');
  const incoming = new Promise<string>((resolve, reject) => {
    receive = resolve;
    timer = setTimeout(() => {
      reject(new Error('MQTT echo timed out'));
    }, 5000);
  });
  // Observe a possible timeout even while publish is still pending.
  const exchange = Promise.all([incoming, client.publish('example/echo', 'hello')]);
  const [payload] = await exchange;
  if (payload !== 'hello') throw new Error('Unexpected MQTT echo');
  await client.ping();
} finally {
  clearTimeout(timer);
  receive = undefined;
  await client.disconnect();
}
console.log('Received an echo on example/echo');
