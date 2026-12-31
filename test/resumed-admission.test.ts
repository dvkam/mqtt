import { expect, test } from 'vitest';
import { OutboundQosOne } from '../src/outboundQosOne.js';
import { PacketIdentifiers } from '../src/packetIdentifiers.js';
import { Operations } from '../src/operations.js';
import { createTransportClient } from '../src/portableClient.js';
import { createSessionState } from '../src/sessionState.js';
import type { ClientSession } from '../src/session.js';
import { exchangeBroker, settle } from './experiments/exchange-broker.js';

const limits = { maxPendingPublishes: 2, maxPendingPublishBytes: 40 };

/** A broker that resumes every session and leaves each acknowledgment to the test. */
function flappingLink(options: Readonly<Partial<typeof limits>> = limits) {
  const broker = exchangeBroker({ connack: (connection) => ({ sessionPresent: connection > 1 }) });
  const sessionState = createSessionState();
  return {
    broker,
    sessionState,
    cut: async (index: number): Promise<void> => {
      broker.connection(index).end();
      await settle();
    },
    connect: async (): Promise<ClientSession> =>
      createTransportClient(broker.transport, {
        clientId: 'resumed-admission',
        cleanStart: false,
        sessionExpiryInterval: 60,
        sessionState,
        keepAlive: 0,
        ...options,
      }).connect(),
  };
}

const full = { code: 'ERR_MQTT_CAPACITY', fatal: false };

test.each([1, 2] as const)('stored QoS %i publications keep their places over connections that drop', async (qos) => {
  const { sessionState, connect, cut } = flappingLink();
  const first = await connect();
  const lost = Promise.allSettled([first.publish('a', 'x', { qos }), first.publish('b', 'x', { qos })]);
  await settle();
  await cut(0);
  await lost;
  for (const index of [1, 2, 3]) {
    const session = await connect();
    await settle();
    await expect(session.publish('c', 'x', { qos })).rejects.toMatchObject(full);
    await expect(session.publish('c', 'x')).rejects.toMatchObject(full);
    expect(sessionState.inFlight.map(({ topic }) => topic)).toEqual(['a', 'b']);
    await cut(index);
  }
});

test('an acknowledgment of a resent publication leaves its place to a waiting one', async () => {
  const { broker, sessionState, connect, cut } = flappingLink();
  const first = await connect();
  const lost = Promise.allSettled([first.publish('a', 'x', { qos: 1 }), first.publish('b', 'x', { qos: 1 })]);
  await settle();
  await cut(0);
  await lost;
  const second = await connect();
  const waiting = second.publish('c', 'x', { qos: 1, wait: true });
  await settle();
  const resent = ['publish a qos 1 id 1 dup', 'publish b qos 1 id 2 dup'];
  expect(broker.sent(1)).toEqual(resent);
  broker.connection(1).deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await settle();
  expect(broker.sent(1)).toEqual([...resent, 'publish c qos 1 id 1']);
  expect(sessionState.inFlight.map(({ topic }) => topic)).toEqual(['b', 'c']);
  for (const messageId of [2, 1]) broker.connection(1).deliver({ cmd: 'puback', messageId, reasonCode: 0 });
  await waiting;
  await Promise.all([second.publish('d', 'x'), second.publish('e', 'x')]);
  await second.disconnect();
});

test('a released QoS 2 publication keeps its place until its PUBCOMP', async () => {
  const { broker, connect, cut } = flappingLink({ maxPendingPublishes: 1 });
  const first = await connect();
  const lost = Promise.allSettled([first.publish('a', 'x', { qos: 2 })]);
  await settle();
  broker.connection(0).deliver({ cmd: 'pubrec', messageId: 1, reasonCode: 0 });
  await settle();
  await cut(0);
  await lost;
  const second = await connect();
  await settle();
  expect(broker.sent(1)).toEqual(['pubrel 1']);
  await expect(second.publish('b', 'x')).rejects.toMatchObject(full);
  broker.connection(1).deliver({ cmd: 'pubcomp', messageId: 1, reasonCode: 0 });
  await settle();
  await second.publish('b', 'x');
  await second.disconnect();
});

test('stored publications count their bytes and go out again above a lower limit', async () => {
  const roomy = flappingLink({ maxPendingPublishBytes: 100 });
  const first = await roomy.connect();
  const lost = Promise.allSettled([first.publish('a', 'x'.repeat(60), { qos: 1 })]);
  await settle();
  await roomy.cut(0);
  await lost;
  const session = await createTransportClient(roomy.broker.transport, {
    clientId: 'resumed-admission',
    cleanStart: false,
    sessionExpiryInterval: 60,
    sessionState: roomy.sessionState,
    keepAlive: 0,
    maxPendingPublishBytes: 50,
  }).connect();
  await settle();
  expect(roomy.broker.sent(1)).toEqual(['publish a qos 1 id 1 dup']);
  await expect(session.publish('b', 'x')).rejects.toMatchObject(full);
  roomy.broker.connection(1).deliver({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  await settle();
  await session.publish('b', 'x');
  await session.disconnect();
});

test('a stopped queue gives back the places of the resends that did not start', () => {
  const identifiers = new PacketIdentifiers();
  const operations = new Operations(1000, () => {});
  const pending = async () => new Promise<void>(() => {});
  const returned: number[] = [];
  const queue = new OutboundQosOne<string, string>(
    1,
    identifiers,
    operations,
    {
      release: (size) => {
        returned.push(size);
      },
    },
    {
      packet: (outgoing) => outgoing,
      publish: pending,
      wrote: () => {},
      failed: (_packet, reason) => (reason instanceof Error ? reason : new Error('failed')),
      ended: () => undefined,
      release: pending,
      resend: pending,
    },
    () => false,
  );
  const stored = (topic: string, messageId: number, budget: number) =>
    [topic, identifiers.claimId(messageId), undefined, budget] as const;
  // The Receive Maximum of 1 lets only the first one start.
  queue.resume([stored('a', 1, 10), stored('b', 2, 20)]);
  const reason = new Error('session ended');
  expect(queue.stop(reason)).toBe(1);
  queue.retire(reason, () => undefined);
  operations.retire(reason);
  expect(returned).toEqual([20]);
});
