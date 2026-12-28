import { performance } from 'node:perf_hooks';
import { encodePacket } from '../../dist/codec.js';
import { createTransportClient, type ByteInbound, type ClientSession } from '../../dist/index.js';

/**
 * The time to deliver one QoS 0 message of 16 bytes to a handler, without a socket. `options` uses the one handler of the
 * client options. The other rows have a handler for each of `filters` subscriptions, and each message is for one of them.
 * A broker names the subscription with an identifier, or the client compares the topic with every filter.
 *
 * Run `pnpm build` and then `node test/bench/subscription-handlers.ts`.
 */
const messages = 200_000;
const rounds = 15;
const payload = new Uint8Array(16);

async function connect(identifiers: boolean, onMessage: () => void): Promise<{ session: ClientSession; inbound: ByteInbound }> {
  const opened = Promise.withResolvers<ByteInbound>();
  const session = await createTransportClient(
    {
      name: 'Bench',
      async open(inbound: Readonly<ByteInbound>) {
        opened.resolve(inbound);
        return Promise.resolve({
          bufferedBytes: 0,
          async write(bytes: Readonly<ArrayLike<number>>) {
            if (bytes[0] === 0x10)
              inbound.bytes(
                encodePacket({
                  cmd: 'connack',
                  sessionPresent: false,
                  reasonCode: 0,
                  subscriptionIdentifiersAvailable: identifiers,
                }),
              );
            if (bytes[0] === 0x82)
              inbound.bytes(encodePacket({ cmd: 'suback', messageId: ((bytes[2] ?? 0) << 8) | (bytes[3] ?? 0), granted: [0] }));
            return Promise.resolve();
          },
          async close() {},
        });
      },
    },
    { clientId: 'bench', onMessage },
  ).connect();
  return { session, inbound: await opened.promise };
}

const results = [];
for (const [name, filters, identifiers] of [
  ['options', 0, true],
  ['identifier', 1, true],
  ['identifier', 100, true],
  ['filter', 1, false],
  ['filter', 10, false],
  ['filter', 100, false],
] as const) {
  let received = 0;
  const count = (): void => {
    received++;
  };
  const { session, inbound } = await connect(identifiers, count);
  for (let index = 0; index < filters; index++)
    await session.subscribe('plant/line' + String(index) + '/+/temperature', { onMessage: count });
  const packets = Array.from({ length: 100 }, (_unused, index) =>
    encodePacket({
      cmd: 'publish',
      topic: 'plant/line' + String(index % Math.max(1, filters)) + '/motor/temperature',
      payload,
      ...(filters > 0 && identifiers ? { subscriptionIdentifiers: [(index % filters) + 1] } : {}),
    }),
  );
  const times: number[] = [];
  for (let round = 0; round < rounds; round++) {
    const started = performance.now();
    for (let index = 0; index < messages; index++) {
      const packet = packets[index % packets.length];
      if (packet !== undefined) inbound.bytes(packet);
    }
    times.push(((performance.now() - started) * 1e6) / messages);
  }
  if (received !== messages * rounds) throw new Error('Lost messages');
  await session.disconnect();
  times.sort((left, right) => left - right);
  results.push({ route: name, filters, medianNs: Math.round(times[rounds >> 1] ?? 0), fastestNs: Math.round(times[0] ?? 0) });
}
console.table(results);
