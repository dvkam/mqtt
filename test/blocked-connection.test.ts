import { expect, test } from 'vitest';
import { createTransportClient } from '../src/portableClient.js';
import { createSessionState } from '../src/sessionState.js';
import { acknowledge, exchangeBroker, settle } from './experiments/exchange-broker.js';

/** Records how often and with what a promise settles. */
function outcomes() {
  const settled: string[] = [];
  return {
    settled,
    watch(name: string, promise: Readonly<Promise<unknown>>): void {
      promise.then(
        () => settled.push(name + ' fulfilled'),
        (reason: unknown) => settled.push(`${name} ${reason instanceof Error ? reason.message : 'rejected'}`),
      );
    },
  };
}

test('a drain of a blocked connection that ended changes nothing on the next one', async () => {
  let buffered = 0;
  const wakes: (() => void)[] = [];
  let removed = 0;
  const broker = exchangeBroker({
    connack: (connection) => ({ sessionPresent: connection > 1 }),
    // The first connection leaves the acknowledgments to the test and settles no write.
    answer: (packet, connection) => (connection === 1 ? undefined : acknowledge(packet)),
    hold: ({ cmd }, connection) => connection === 1 && cmd !== 'connect',
    buffered: () => buffered,
    onDrain: (wake) => {
      wakes.push(wake);
      return () => {
        removed++;
      };
    },
  });
  const sessionState = createSessionState();
  const connect = async () =>
    createTransportClient(broker.transport, {
      clientId: 'blocked',
      cleanStart: false,
      sessionExpiryInterval: 60,
      sessionState,
      keepAlive: 0,
      maxBufferedBytes: 64,
      reservedControlBytes: 16,
    }).connect();
  const record = outcomes();
  const { settled } = record;

  const first = await connect();
  record.watch('exchange', first.publish('a', '', { qos: 2 }));
  record.watch('QoS 0', first.publish('b', ''));
  broker.connection(0).deliver({ cmd: 'pubrec', messageId: 1, reasonCode: 0 });
  await settle();
  // The publications filled their share of the buffer, so only control packets can follow.
  buffered = 48;
  record.watch('waiting', first.publish('c', '', { wait: true }));
  record.watch('ping', first.ping());
  await settle();
  expect(broker.sent(0)).toEqual(['publish a qos 2 id 1', 'publish b qos 0 id undefined', 'pubrel 1', 'pingreq']);
  expect(settled).toEqual([]);

  broker.connection(0).end();
  await settle();
  buffered = 0;
  const second = await connect();
  await settle();
  const closed = 'Exchange broker connection closed';
  expect(settled).toEqual([`exchange ${closed}`, `QoS 0 ${closed}`, `waiting ${closed}`, `ping ${closed}`]);
  const before = { settled: [...settled], first: broker.sent(0), second: broker.sent(1) };
  expect(before.second).toEqual(['pubrel 1']);

  expect(wakes).toHaveLength(1);
  expect(removed).toBe(1);
  for (const wake of wakes) wake();
  broker.releaseWrites();
  await settle();
  expect({ settled, first: broker.sent(0), second: broker.sent(1) }).toEqual(before);

  await second.publish('e', '', { qos: 1 });
  expect(broker.sent(1)).toEqual(['pubrel 1', 'publish e qos 1 id 1']);
  await second.disconnect();
});
