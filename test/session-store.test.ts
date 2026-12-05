import { expect, test } from 'vitest';
import { MqttError } from '../src/mqttError.js';
import { bindSessionState } from '../src/sessionState.js';
import { connectionInfo, durableSession, type DurableSession, type DurableSessionOptions } from './experiments/durable-session.js';
import { failedCases, testSessionStore, type SessionStore } from './session-store-conformance.js';

function durable(store: DurableSession, settle: () => Promise<void>): SessionStore {
  return {
    binding: store.binding,
    durable: { settle, batches: store.batches, reopen: () => durable(store.reopen(), settle), fail: store.fail },
  };
}

/** A store whose commits wait until the suite resolves them. */
function byHand(): SessionStore {
  let current = durableSession({ mode: 'hand' });
  const settle = async (): Promise<void> => {
    current.flush();
    await Promise.resolve();
  };
  const wrap = (store: DurableSession): SessionStore => ({
    binding: store.binding,
    durable: {
      settle,
      batches: store.batches,
      reopen() {
        current = store.reopen();
        return wrap(current);
      },
      fail: store.fail,
    },
  });
  return wrap(current);
}

/** A store that writes the changes of one loop turn as one batch. */
function grouped(fault?: DurableSessionOptions['fault']): SessionStore {
  const wrap = (store: DurableSession): SessionStore => durable(store, store.idle);
  return wrap(durableSession({ mode: 'grouped', ...(fault === undefined ? {} : { fault }) }));
}

testSessionStore('the session state in memory', false, () => ({ binding: bindSessionState() }));
testSessionStore('a store whose commits the test resolves', true, byHand);
testSessionStore('a store with a group commit', true, () => grouped());

test.each([false, true])('the in-memory lease releases its outgoing records after reset is %s', (reset) => {
  const binding = bindSessionState();
  const lease = binding.claim('client');
  if (lease instanceof MqttError) throw lease;
  const publication = {
    topic: 'stored',
    payload: Uint8Array.of(1, 2),
    payloadBytes: 2,
    retain: false,
    properties: undefined,
    propertyBytes: 1,
    qos: 2 as const,
  };
  lease.resume(connectionInfo(), false);
  lease.record(publication, 1);
  lease.record(publication, 2);
  lease.received(2, 0, false);
  if (reset) binding.drop();
  const stored = binding.state.inFlight;
  void lease.release();

  expect(() => {
    lease.record(publication, 1);
    lease.record(publication, 2);
  }).not.toThrow();
  expect(binding.state.inFlight).toEqual(stored);
});

test('the suite finds a store that starts its batch inside the first commit of a turn', async () => {
  // The batch then holds one change, and every other change of the turn waits for a second write.
  expect(await failedCases(() => grouped('eager batch'))).toEqual(['the changes of one turn share one batch']);
});

test('the suite finds a store whose commit returns undefined for the batch that it starts', async () => {
  // The client takes undefined for "everything is durable" and writes the packet before the record is on the disk.
  expect(await failedCases(() => grouped('lost promise'))).toEqual([
    'commit returns a promise while a change is not durable, and undefined once all are',
    'the changes of one turn share one batch',
    'the release of a lease returns its last commit, and the state can be claimed at once',
    'a store that failed rejects every commit and refuses the next claim',
  ]);
});
