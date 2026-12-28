import { expect, test, vi } from 'vitest';
import { createReconnectingClient, createTransportClient, type SessionEndObserver } from '../src/portableClient.js';
import { exchangeBroker, settle } from './experiments/exchange-broker.js';

const message = { cmd: 'publish', topic: 'other', payload: 'test' } as const;

test.each([false, true])('onMessage rejection ends the session without blocking QoS 0, with routes: %s', async (routes) => {
  const peer = exchangeBroker();
  const failure = new Error('delivery failed');
  const pending = Promise.withResolvers<void>();
  const onSessionEnd = vi.fn<SessionEndObserver>();
  const calls: string[] = [];
  const options = {
    clientId: 'receiver',
    onSessionEnd,
    async onMessage({ topic }: Readonly<{ topic: string }>) {
      calls.push(topic);
      await pending.promise;
    },
  };
  const session = await createTransportClient(peer.transport, options).connect();
  if (routes) await session.subscribe('sub', { onMessage() {} });
  peer.connection(0).deliver(message);
  peer.connection(0).deliver({ ...message, topic: 'next' });
  expect(calls).toEqual(['other', 'next']);
  expect(onSessionEnd).not.toHaveBeenCalled();
  pending.reject(failure);
  await settle();
  expect(onSessionEnd).toHaveBeenCalledExactlyOnceWith({ kind: 'error', error: failure });
  await expect(session.ping()).rejects.toBe(failure);
});

test.each([false, true])('handlers and observers have no receiver, with fallback only: %s', async (fallback) => {
  const peer = exchangeBroker();
  const handler = vi.fn<() => void>();
  const subscription = vi.fn<() => void>();
  const onDiagnostic = vi.fn<() => void>();
  const onSessionEnd = vi.fn<SessionEndObserver>();
  const onReconnect = vi.fn<() => void>();
  const client = createReconnectingClient(
    createTransportClient.bind(undefined, peer.transport),
    {
      clientId: 'receiver',
      onDiagnostic,
      onSessionEnd,
      ...(fallback ? { onUnhandledMessage: handler } : { onMessage: handler, onQosOneMessage: handler, onQosTwoMessage: handler }),
    },
    { onReconnect },
  );
  const session = await client.session();
  const connection = peer.connection(0);
  connection.deliver(message);
  await session.subscribe('sub', { onMessage: subscription });
  connection.deliver({ ...message, topic: 'sub' });
  connection.deliver(message);
  connection.deliver({ ...message, qos: 1, messageId: 1 });
  connection.deliver({ ...message, qos: 2, messageId: 2 });
  await settle();
  connection.deliver({ cmd: 'pubrel', messageId: 2, reasonCode: 0 });
  await settle();
  await client.disconnect();
  await settle();
  expect(handler).toHaveBeenCalledTimes(4);
  for (const callback of [handler, subscription, onDiagnostic, onSessionEnd, onReconnect]) {
    expect(callback).toHaveBeenCalled();
    for (const receiver of callback.mock.contexts) expect(receiver).toBeUndefined();
  }
});
