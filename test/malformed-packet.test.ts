import { expect, test, vi } from 'vitest';
import { createTransportClient, ProtocolInputError, type ByteClientOptions, type SessionEnd } from '../src/portableClient.js';
import { createReconnectingClient, type ReconnectEvent } from '../src/reconnect.js';
import { exchangeBroker, settle } from './experiments/exchange-broker.js';

const malformed = [
  ['reserved DISCONNECT flags', [0xe1, 0]],
  ['reserved AUTH flags', [0xf1, 0]],
  ['invalid PUBREL flags', [0x60]],
  ['invalid flags before the direction check', [0x11]],
  ['both PUBLISH QoS bits', [0x36]],
  ['reserved packet type', [0]],
  ['overlong Remaining Length', [0xd0, 0x80, 0x80, 0x80, 0x80]],
  ['non-canonical Remaining Length', [0xd0, 0x80, 0]],
  ['truncated packet identifier', [0x40, 1, 0]],
  ['a body on PINGRESP', [0xd0, 1, 0]],
  ['invalid topic UTF-8', [0x30, 4, 0, 1, 0xc0, 0]],
  ['a truncated property', [0x40, 6, 0, 1, 0, 2, 0x1f, 0]],
  ['a property on the wrong packet', [0x30, 7, 0, 1, 0x74, 3, 0x13, 0, 60]],
] as const;

const protocolErrors = [
  ['a reserved PUBACK reason code', [0x40, 3, 0, 1, 1]],
  ['a repeated Reason String', [0x90, 10, 0, 1, 6, 0x1f, 0, 0, 0x1f, 0, 0, 0]],
  ['a zero Subscription Identifier', [0x30, 6, 0, 1, 0x74, 2, 0x0b, 0]],
] as const;

test.each([
  ...malformed.map(([name, bytes]) => ({ name, bytes, reasonCode: 0x81 })),
  ...protocolErrors.map(([name, bytes]) => ({ name, bytes, reasonCode: 0x82 })),
])(
  'sends one DISCONNECT for $name and rejects further input',
  async ({ bytes, reasonCode }: Readonly<{ bytes: readonly number[]; reasonCode: number }>) => {
    const peer = exchangeBroker();
    const ends: SessionEnd[] = [];
    const onMessage = vi.fn<() => void>();
    const session = await createTransportClient(peer.transport, {
      clientId: 'malformed',
      onMessage,
      onSessionEnd(event) {
        ends.push(event);
      },
    }).connect();
    const remote = peer.connection(0);
    const publication = [0x30, 4, 0, 1, 0x61, 0];
    remote.deliverBytes([...publication, ...bytes, ...publication]);
    remote.deliverBytes(bytes);
    await settle();
    expect(remote.frames).toEqual([[0xe0, 1, reasonCode]]);
    expect(remote.closes).toEqual([true]);
    expect(onMessage).toHaveBeenCalledOnce();
    const failure = await session.ping().catch((reason: unknown) => reason);
    expect(failure).toBeInstanceOf(ProtocolInputError);
    expect(failure).toMatchObject({ code: 'ERR_MQTT_PROTOCOL', fatal: true, reasonCode });
    expect(ends).toEqual([{ kind: 'error', error: failure }]);
    await expect(session.ping()).rejects.toBe(failure);
  },
);

test.each([
  ['invalid CONNACK header', [0x21], 0x81],
  ['truncated CONNACK', [0x20, 1, 0], 0x81],
  ['zero Receive Maximum', [0x20, 6, 0, 0, 3, 0x21, 0, 0], 0x82],
  ['invalid Maximum QoS', [0x20, 5, 0, 0, 2, 0x24, 2], 0x82],
] as const)('reports %s before activation without writing DISCONNECT', async (_name, early, reasonCode) => {
  const peer = exchangeBroker({ early });
  await expect(createTransportClient(peer.transport, { clientId: 'opening' }).connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_PROTOCOL',
    fatal: true,
    reasonCode,
  });
  expect(peer.connection(0).frames).toEqual([]);
  expect(peer.connection(0).closes).toEqual([true]);
});

test('a handler error keeps its identity and causes no protocol notice', async () => {
  const peer = exchangeBroker();
  const failure = new Error('handler failure');
  const session = await createTransportClient(peer.transport, {
    clientId: 'handler',
    onMessage() {
      throw failure;
    },
  }).connect();
  const remote = peer.connection(0);
  remote.deliverBytes([0x30, 4, 0, 1, 0x61, 0]);
  await settle();
  await expect(session.ping()).rejects.toBe(failure);
  expect(remote.frames).toEqual([]);
});

test('malformed broker input stops a reconnecting client', async () => {
  const peer = exchangeBroker();
  const events: ReconnectEvent[] = [];
  const client = createReconnectingClient<ByteClientOptions>(
    createTransportClient.bind(undefined, peer.transport),
    { clientId: 'malformed' },
    {
      onReconnect(event) {
        events.push(event);
      },
    },
  );
  await client.session();
  peer.connection(0).deliverBytes([0xe1, 0]);
  await settle();
  expect(events.at(-1)).toMatchObject({
    kind: 'stopped',
    reason: 'fatal',
    error: { code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x81 },
  });
  await expect(client.session()).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x81 });
});
