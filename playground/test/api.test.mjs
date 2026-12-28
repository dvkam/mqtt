// Drives every playground interaction headlessly through createPlayground() without a browser or DOM.
// Run from the repository root after installing the packed tarball into playground.
import assert from 'node:assert/strict';
import { test } from 'node:test';
import { createPlayground } from '../src/api.ts';

/**
 * Waits until `predicate(playground.getState())` becomes true, or fails after `timeoutMs`.
 * @param {Readonly<import('../src/api.ts').PlaygroundApi>} playground
 * @param {(state: import('../src/api.ts').PlaygroundState) => boolean} predicate
 * @param {number} [timeoutMs]
 * @returns {Promise<import('../src/api.ts').PlaygroundState>}
 */
async function waitForState(playground, predicate, timeoutMs = 5000) {
  const initial = playground.getState();
  if (predicate(initial)) return initial;
  /** @type {Promise<import('../src/api.ts').PlaygroundState>} */
  const pending = new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      stop();
      reject(new Error(`Timed out waiting for playground state: ${JSON.stringify(playground.getState().status)}`));
    }, timeoutMs);
    const stop = playground.onStateChange((state) => {
      if (!predicate(state)) return;
      clearTimeout(timer);
      stop();
      resolve(state);
    });
  });
  return pending;
}

await test('every form field setter updates state and persists only nonsecret fields', () => {
  /** @type {Map<string, string>} */
  const store = new Map();
  const playground = createPlayground({
    readStored: (key) => store.get(key) ?? null,
    writeStored: (key, value) => {
      if (value === null) store.delete(key);
      else store.set(key, value);
    },
  });

  assert.equal(playground.getState().connectionState, 'idle');
  assert.equal(playground.getState().controls.urlDisabled, true);
  assert.equal(playground.getState().controls.connectDisabled, false);
  assert.equal(playground.getState().controls.subscribeDisabled, true);
  assert.equal(playground.getState().controls.publishDisabled, true);
  assert.equal(playground.getState().controls.disconnectDisabled, true);
  assert.equal(playground.getState().controls.dropDisabled, true);
  assert.equal(playground.getState().controls.retryNowDisabled, true);

  playground.setMode('broker');
  playground.setUrl('ws://127.0.0.1:19999');
  playground.setClientId('api-client');
  playground.setUsername('secret-user');
  playground.setPassword('secret-pass');
  playground.setWillTopic('api/status');
  playground.setFilter('api/#');
  playground.setSubscribeQos(1);
  playground.setTopic('api/hello');
  playground.setPayload('secret-payload');
  playground.setPublishQos(1);
  playground.setRetain(true);
  playground.setDrain(false);
  playground.setSendWill(true);

  const state = playground.getState();
  assert.equal(state.controls.urlDisabled, false);
  assert.deepEqual(state.fields, {
    mode: 'broker',
    url: 'ws://127.0.0.1:19999',
    clientId: 'api-client',
    username: 'secret-user',
    password: 'secret-pass',
    willTopic: 'api/status',
    filter: 'api/#',
    subscribeQos: 1,
    topic: 'api/hello',
    payload: 'secret-payload',
    publishQos: 1,
    retain: true,
    drain: false,
    sendWill: true,
  });

  const serialized = JSON.stringify([...store.entries()]);
  assert.ok(!serialized.includes('secret-user'), 'storage holds no user name');
  assert.ok(!serialized.includes('secret-pass'), 'storage holds no password');
  assert.ok(!serialized.includes('secret-payload'), 'storage holds no payload');

  // A URL carrying credentials or a query must be removed from storage.
  playground.setUrl('ws://user:pass@127.0.0.1:18900?token=1');
  assert.equal(store.has('playground.url'), false);
  playground.setUrl('ws://127.0.0.1:19999');
  assert.equal(store.get('playground.url'), 'ws://127.0.0.1:19999');

  // A fresh instance restores the persisted nonsecret fields and resets secrets.
  const reloaded = createPlayground({
    readStored: (key) => store.get(key) ?? null,
  });
  const restored = reloaded.getState().fields;
  assert.equal(restored.mode, 'broker');
  assert.equal(restored.url, 'ws://127.0.0.1:19999');
  assert.equal(restored.clientId, 'api-client');
  assert.equal(restored.willTopic, 'api/status');
  assert.equal(restored.filter, 'api/#');
  assert.equal(restored.subscribeQos, 1);
  assert.equal(restored.topic, 'api/hello');
  assert.equal(restored.publishQos, 1);
  assert.equal(restored.username, '');
  assert.equal(restored.password, '');
});

await test('broker URL validation reports errors, focuses URL when unrecoverable, and offers ws:// recovery', () => {
  let focusedUrl = 0;
  const playground = createPlayground({
    onFocusUrl() {
      focusedUrl += 1;
    },
  });

  playground.setMode('broker');
  playground.setUrl('not a url');
  assert.equal(playground.connect(), false);
  assert.equal(playground.getState().urlInvalid, true);
  assert.equal(playground.getState().recovery, undefined);
  assert.equal(focusedUrl, 1);
  assert.equal(playground.recover(), false);

  playground.setUrl('http://127.0.0.1:18900/mqtt');
  assert.equal(playground.connect(), false);
  assert.equal(playground.getState().urlInvalid, true);
  assert.equal(playground.getState().recovery?.label, 'Use ws://127.0.0.1:18900/mqtt');

  playground.setUrl('ws://127.0.0.1:18900/mqtt#frag');
  assert.equal(playground.connect(), false);
  assert.equal(playground.getState().urlInvalid, true);
  assert.equal(playground.getState().recovery?.label, 'Use ws://127.0.0.1:18900/mqtt');
});

await test('every scripted broker interaction works end to end through PlaygroundApi', async () => {
  const playground = createPlayground({ initialDelayMs: 5000 });
  playground.setFields({
    mode: 'scripted',
    clientId: 'api-e2e',
    willTopic: 'api/e2e/status',
  });

  assert.equal(playground.connect(), true);
  assert.equal(playground.connect(), false, 'connect() is a no-op while not idle');
  const connected = await waitForState(playground, (state) => state.connectionState === 'connected');
  assert.equal(connected.snapshot?.clientId, 'api-e2e');
  assert.equal(connected.controls.dropDisabled, false);

  const sub = await playground.subscribe({ filter: 'api/e2e/#', qos: 1 });
  assert.deepEqual(sub, { ok: true, filter: 'api/e2e/#', grantedQos: 1 });

  const pub0 = await playground.publish({ topic: 'api/e2e/qos0', payload: 'hello-0', qos: 0, retain: false });
  assert.deepEqual(pub0, { ok: true, topic: 'api/e2e/qos0', qos: 0 });
  const pub1 = await playground.publish({ topic: 'api/e2e/qos1', payload: 'hello-1', qos: 1, retain: false });
  assert.deepEqual(pub1, { ok: true, topic: 'api/e2e/qos1', qos: 1 });
  await waitForState(playground, (state) => state.logs.messages.some((entry) => entry.text.includes('hello-1')));

  // Retained message and empty-payload removal.
  await playground.publish({ topic: 'api/e2e/retained', payload: 'kept', qos: 1, retain: true });
  await playground.subscribe({ filter: 'api/e2e/retained', qos: 0 });
  await waitForState(playground, (state) =>
    state.logs.messages.some((entry) => entry.text === 'api/e2e/retained [QoS 0, retained] kept'),
  );
  await playground.publish({ topic: 'api/e2e/retained', payload: '', qos: 1, retain: true });

  // Invalid topic leaves the session usable.
  const badPub = await playground.publish({ topic: 'api/+', payload: 'bad', qos: 0, retain: false });
  assert.equal(badPub.ok, false);
  assert.match(badPub.error, /ERR_MQTT_INVALID_ARGUMENT/u);
  assert.equal(playground.getState().connectionState, 'connected');

  assert.equal(playground.retryNow(), false, 'retryNow() returns false while connected');

  // Drop with an unacknowledged QoS 1 publish, recover immediately, and observe resubscription and retained Will.
  const unacked = playground.publish({ topic: 'playground/unacknowledged', payload: 'lost', qos: 1, retain: false });
  assert.equal(playground.drop(), true);
  const failedUnacked = await unacked;
  assert.equal(failedUnacked.ok, false);
  const waiting = await waitForState(playground, (state) => state.connectionState === 'waiting');
  assert.equal(waiting.recovery?.label, 'Retry now');
  assert.equal(playground.recover(), true);

  await waitForState(
    playground,
    (state) =>
      state.connectionState === 'connected' &&
      state.logs.reconnects.some((entry) => entry.text.includes('connected generation 2')) &&
      state.logs.messages.some((entry) => entry.text === 'api/e2e/status [QoS 0, retained] offline'),
  );

  const disc = await playground.disconnect({ drain: true, sendWill: false });
  assert.deepEqual(disc, { ok: true });
  const idle = await waitForState(playground, (state) => state.connectionState === 'idle');
  assert.equal(idle.status.text, 'Not connected.');
  assert.equal(idle.controls.connectDisabled, false);
  assert.equal(idle.controls.disconnectDisabled, true);
  assert.ok(idle.logs.diagnostics.some((entry) => entry.text === 'outbound connect'));
});

await test('subscribe, publish and disconnect report failure without an active session or client', async () => {
  const playground = createPlayground();
  const sub = await playground.subscribe({ filter: 'api/offline', qos: 1 });
  assert.deepEqual(sub, { ok: false, filter: 'api/offline', error: 'Not connected.' });
  const pub = await playground.publish({ topic: 'api/offline', payload: 'x', qos: 1, retain: false });
  assert.deepEqual(pub, { ok: false, topic: 'api/offline', error: 'Not connected.' });
  const disc = await playground.disconnect();
  assert.deepEqual(disc, { ok: false, error: 'Not connected.' });
  assert.equal(
    playground.getState().logs.results.some((entry) => entry.text.includes('PUBACK')),
    false,
  );
});

await test('disconnect called during the Connecting notification cancels the attempt', async () => {
  const playground = createPlayground();
  /** @type {Promise<import('../src/api.ts').DisconnectOutcome> | undefined} */
  let cancelResult;
  const stop = playground.onStateChange((state) => {
    if (state.connectionState === 'waiting' && state.status.text === 'Connecting.' && cancelResult === undefined)
      cancelResult = playground.disconnect();
  });
  try {
    assert.equal(playground.connect(), true);
    assert.ok(cancelResult !== undefined, 'listener observed the Connecting notification');
    const outcome = await cancelResult;
    assert.deepEqual(outcome, { ok: true });
    const idle = await waitForState(playground, (state) => state.connectionState === 'idle');
    assert.equal(idle.snapshot, undefined);
    assert.equal(
      idle.logs.reconnects.some((entry) => entry.text.includes('connected generation')),
      false,
    );
  } finally {
    stop();
  }
});

await test('the playground never stores a fragment, a query, credentials or a non-WebSocket URL', () => {
  const saved = new Map();
  const api = createPlayground({
    writeStored(key, value) {
      if (value === null) saved.delete(key);
      else saved.set(key, value);
    },
  });
  for (const url of [
    'ws://host/#token=private',
    'wss://host/?token=private',
    'ws://user:private@host/',
    'data:text/plain,private',
  ]) {
    api.setUrl('ws://host/');
    api.setFields({ url });
    assert.equal(saved.has('playground.url'), false);
  }
});

await test('the recovery button never shows a token or connects to a broker the caller replaced', () => {
  const api = createPlayground();
  api.setFields({ mode: 'broker', url: 'https://first.example/mqtt?token=private' });
  assert.equal(api.connect(), false);
  assert.doesNotMatch(JSON.stringify(api.getState().recovery), /private/u);
  api.setUrl('http://first.example/mqtt');
  assert.equal(api.connect(), false);
  api.setFields({ url: 'wss://second.example/mqtt' });
  assert.equal(api.getState().urlInvalid, false);
  assert.equal(api.recover(), false);
  assert.equal(api.getState().fields.url, 'wss://second.example/mqtt');
  api.setUrl('invalid private');
  assert.equal(api.connect(), false);
  assert.doesNotMatch(JSON.stringify(api.getState().logs), /private/u);
});

await test('the scripted broker delivers all retained QoS 1 messages at Receive Maximum 1', async () => {
  const api = createPlayground();
  api.connect();
  await waitForState(api, (state) => state.connectionState === 'connected');
  for (const topic of ['a/1', 'a/2', 'a/3']) await api.publish({ topic, qos: 1, retain: true });
  await api.subscribe({ filter: 'a/#', qos: 1 });
  const result = await waitForState(api, (state) => state.logs.messages.length === 3 || state.connectionState !== 'connected');
  assert.equal(result.connectionState, 'connected');
  assert.deepEqual(
    result.logs.messages.map((entry) => entry.text),
    ['a/3 [QoS 1, retained] Hello', 'a/2 [QoS 1, retained] Hello', 'a/1 [QoS 1, retained] Hello'],
  );
  await api.disconnect();
});

await test('the scripted broker rejects shared filters it cannot match', async () => {
  const api = createPlayground();
  api.connect();
  await waitForState(api, (state) => state.connectionState === 'connected');
  const result = await api.subscribe({ filter: '$share/group/a' });
  await api.disconnect();
  assert.equal(result.ok, false);
  assert.match(result.error, /ERR_MQTT_INVALID_ARGUMENT/u);
});

await test('a disconnect in a listener cannot leave later listeners showing the old state', () => {
  const api = createPlayground();
  let last;
  api.onStateChange((state) => {
    if (state.status.text === 'Connecting.') void api.disconnect();
  });
  api.onStateChange((state) => {
    last = state.connectionState;
  });
  api.connect();
  assert.equal(last, api.getState().connectionState);
});

await test('each playground log keeps only its 200 most recent entries', async () => {
  const api = createPlayground();
  for (let count = 0; count <= 200; count++) await api.publish({ topic: String(count) });
  const { results } = api.getState().logs;
  assert.equal(results.length, 200);
  assert.match(results[0].text, /^publish 200 /u);
  assert.match(results.at(-1).text, /^publish 1 /u);
});
