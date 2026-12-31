// Drives every playground interaction headlessly through createPlayground() without a browser or DOM.
// Run from the repository root after installing the packed tarball into playground.
import assert from 'node:assert/strict';
import { once } from 'node:events';
import { test } from 'node:test';
import { setImmediate as macrotask } from 'node:timers/promises';
import { PacketDecoder } from 'durable-mqtt/codec';
import { WebSocketServer } from 'ws';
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
  assert.equal(playground.getState().controls.clientStatusDisabled, true);
  assert.equal(playground.clientStatus(), undefined);

  playground.setMode('broker');
  playground.setUrl('ws://127.0.0.1:19999');
  playground.setClientId('api-client');
  playground.setUsername('secret-user');
  playground.setPassword('secret-pass');
  playground.setScram(true);
  playground.setWillTopic('api/status');
  playground.setKeepAlive(30);
  playground.setReceiveMaximum(8);
  playground.setConcurrency(4);
  playground.setFilter('api/#');
  playground.setSubscribeQos(2);
  playground.setNoLocal(true);
  playground.setRetainAsPublished(true);
  playground.setRetainHandling(1);
  playground.setOwnHandler(true);
  playground.setTopic('api/hello');
  playground.setPayload('secret-payload');
  playground.setPublishQos(1);
  playground.setRetain(true);
  playground.setTag('order-7');
  playground.setWait(true);
  playground.setCopies(3);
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
    scram: true,
    willTopic: 'api/status',
    keepAlive: 30,
    receiveMaximum: 8,
    concurrency: 4,
    filter: 'api/#',
    subscribeQos: 2,
    noLocal: true,
    retainAsPublished: true,
    retainHandling: 1,
    ownHandler: true,
    topic: 'api/hello',
    payload: 'secret-payload',
    publishQos: 1,
    retain: true,
    tag: 'order-7',
    wait: true,
    copies: 3,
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
  assert.equal(restored.subscribeQos, 2);
  assert.equal(restored.keepAlive, 30);
  assert.equal(restored.receiveMaximum, 8);
  assert.equal(restored.concurrency, 4);
  assert.equal(restored.topic, 'api/hello');
  assert.equal(restored.publishQos, 1);
  assert.equal(restored.username, '');
  assert.equal(restored.password, '');
});

await test('the playground waits for corrected credentials after a refused login', async () => {
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0 });
  try {
    await once(server, 'listening');
    const address = server.address();
    assert.ok(typeof address === 'object' && address !== null);
    server.on('connection', (socket) => {
      socket.once('message', () => {
        socket.send(Uint8Array.of(0x20, 3, 0, 0x86, 0));
      });
    });
    const playground = createPlayground();
    playground.setFields({ mode: 'broker', url: `ws://127.0.0.1:${address.port}`, username: 'user' });
    playground.setPassword('outdated');
    assert.equal(playground.connect(), true);
    const state = await waitForState(playground, (current) => current.connectionState === 'idle');
    assert.match(state.status.text, /Repeated failures can lock the account/u);
    assert.equal(state.recovery?.label, 'Connect again');
    assert.match(state.logs.reconnects[0]?.text ?? '', /^stopped: refused ERR_MQTT_REFUSED reason 0x86/u);
  } finally {
    for (const socket of server.clients) socket.terminate();
    server.close();
  }
});

await test('a login with SCRAM sends the first message of the exchange and no password', async () => {
  const server = new WebSocketServer({ host: '127.0.0.1', port: 0 });
  try {
    await once(server, 'listening');
    const address = server.address();
    assert.ok(typeof address === 'object' && address !== null);
    const playground = createPlayground();
    playground.setFields({ mode: 'broker', url: `ws://127.0.0.1:${address.port}`, username: 'user', scram: true });
    assert.equal(playground.connect(), false);
    assert.match(playground.getState().status.text, /The SCRAM password must not be empty/u);
    playground.setPassword('secret-pass');
    /** @type {Promise<import('ws').RawData>} */
    const received = new Promise((resolve) => {
      server.once('connection', (socket) => {
        socket.once('message', resolve);
      });
    });
    assert.equal(playground.connect(), true);
    const data = await received;
    assert.ok(Buffer.isBuffer(data));
    const connect = new PacketDecoder().push(data).find(({ cmd }) => cmd === 'connect');
    assert.ok(connect?.cmd === 'connect');
    assert.equal(connect.username, 'user');
    assert.equal(connect.password, undefined);
    assert.equal(connect.authenticationMethod, 'SCRAM-SHA-256');
    assert.match(new TextDecoder().decode(connect.authenticationData), /^n,,n=user,r=/u);
    assert.ok(!data.includes('secret-pass'));
    await playground.disconnect();
  } finally {
    for (const socket of server.clients) socket.terminate();
    server.close();
  }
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

  assert.deepEqual(await playground.request('x'), { ok: false, error: 'Not connected.' });
  assert.equal(playground.connect(), true);
  assert.equal(playground.connect(), false, 'connect() is a no-op while not idle');
  const connected = await waitForState(playground, (state) => state.connectionState === 'connected');
  assert.equal(connected.snapshot?.clientId, 'api-e2e');
  assert.equal(connected.snapshot.authenticationMethod, 'playground-echo');
  assert.equal(await playground.reauthenticate(), true);
  assert.equal(await playground.reauthenticate(), true);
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

  // The page answers its own request, and a second call reuses the subscriptions.
  assert.deepEqual(await playground.request('one'), { ok: true, reply: 'Echo: one' });
  assert.deepEqual(await playground.request('two'), { ok: true, reply: 'Echo: two' });
  assert.ok(playground.getState().logs.results.some(({ text }) => text === 'request playground/echo answered: Echo: two'));

  assert.equal(playground.retryNow(), false, 'retryNow() returns false while connected');

  // The call ends with the answer, whose publication can still wait for its PUBACK here.
  await macrotask();
  // Drop with an unacknowledged QoS 1 publish, recover immediately, and observe resubscription and retained Will.
  const unacked = playground.publish({
    topic: 'playground/unacknowledged',
    payload: 'lost',
    qos: 1,
    retain: false,
    tag: 'order-7',
  });
  const status = playground.clientStatus();
  assert.equal(status?.state, 'connected');
  assert.equal(status.session?.publishing.activeExchanges, 1, 'the publication without an acknowledgment');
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

  assert.ok(playground.getState().logs.reconnects.some(({ text }) => /playground\/unacknowledged #\d+ tag order-7$/u.test(text)));

  assert.deepEqual(await playground.request('three'), { ok: true, reply: 'Echo: three' }, 'on the new connection');

  const disc = await playground.disconnect({ drain: true, sendWill: false });
  assert.deepEqual(disc, { ok: true });
  const idle = await waitForState(playground, (state) => state.connectionState === 'idle');
  assert.equal(idle.status.text, 'Not connected.');
  assert.equal(idle.controls.connectDisabled, false);
  assert.equal(idle.controls.disconnectDisabled, true);
  assert.ok(idle.logs.diagnostics.some((entry) => entry.text === 'outbound connect'));
});

await test('QoS 2, a handler for one filter, the subscription options and unsubscribe work through PlaygroundApi', async () => {
  const api = createPlayground();
  api.connect();
  await waitForState(api, (state) => state.connectionState === 'connected');
  const messages = () => api.getState().logs.messages.map((entry) => entry.text);

  assert.deepEqual(await api.subscribe({ filter: 'own/#', qos: 2, ownHandler: true }), {
    ok: true,
    filter: 'own/#',
    grantedQos: 2,
  });
  assert.equal((await api.subscribe({ filter: 'silent/#', noLocal: true, ownHandler: false })).ok, true);
  assert.deepEqual(await api.publish({ topic: 'own/a', payload: 'two', qos: 2 }), { ok: true, topic: 'own/a', qos: 2 });
  assert.equal((await api.publish({ topic: 'silent/a', payload: 'mine' })).ok, true);
  await waitForState(api, (state) => state.logs.messages.length > 0);
  assert.deepEqual(messages(), ['own/a [QoS 2, handler of own/#] two']);

  const reconnect = async () => {
    api.drop();
    await waitForState(api, (state) => state.connectionState === 'waiting');
    assert.equal(api.recover(), true);
  };
  const restored = () => api.getState().logs.results.filter((entry) => entry.text.endsWith(' again after the reconnect')).length;
  await reconnect();
  await waitForState(api, () => restored() === 2);
  await api.publish({ topic: 'own/b', payload: 'after' });
  await waitForState(api, (state) => state.logs.messages.length > 1);
  assert.equal(messages()[0], 'own/b [QoS 2, handler of own/#] after', 'a reconnect keeps the handler and the options');

  assert.deepEqual(await api.unsubscribe('own/#'), { ok: true, filter: 'own/#' });
  await api.publish({ topic: 'own/c', payload: 'nobody' });
  assert.equal(messages().length, 2);

  await api.unsubscribe('silent/#');
  // These requests go out in the snapshot that shows the new connection, before the page restores a filter.
  await api.subscribe({ filter: 'own/#', qos: 2, noLocal: false, ownHandler: true });
  await api.subscribe({ filter: 'other/#', qos: 0, ownHandler: false });
  await reconnect();
  /** @type {Promise<{ ok: boolean }>[]} */
  const requests = [];
  const stop = api.onStateChange((state) => {
    if (state.connectionState !== 'connected') return;
    stop();
    requests.push(api.unsubscribe('own/#'), api.subscribe({ filter: 'other/#', qos: 1, ownHandler: true }));
  });
  await waitForState(api, () => requests.length > 0);
  for (const result of await Promise.all(requests)) assert.equal(result.ok, true);
  await api.publish({ topic: 'own/d', payload: 'nobody' });
  await api.publish({ topic: 'other/a', payload: 'changed', qos: 1 });
  await waitForState(api, (state) => state.logs.messages.length > 2);
  assert.deepEqual(messages().slice(0, -2), ['other/a [QoS 1, handler of other/#] changed']);
  assert.equal(restored(), 2, 'the page restores neither filter over these requests');
  await api.disconnect();
  assert.deepEqual(await api.unsubscribe('own/#'), { ok: false, filter: 'own/#', error: 'Not connected.' });
});

await test('the results panel shows the broker answer when no subscription matches', async () => {
  const api = createPlayground();
  api.connect();
  await waitForState(api, (state) => state.connectionState === 'connected');
  for (const qos of [1, 2]) {
    const result = await api.publish({ topic: 'unmatched', qos });
    assert.equal(result.ok, true);
    assert.match(api.getState().logs.results[0].text, /0x10.*No matching subscribers/u);
  }
  await api.disconnect();
});

await test('copies over the publication limit fail without wait and all go out with it', async () => {
  const api = createPlayground();
  api.connect();
  await waitForState(api, (state) => state.connectionState === 'connected');
  const full = await api.publish({ topic: 't', qos: 1, copies: 40 });
  assert.equal(full.ok, false);
  assert.match(full.error, /ERR_MQTT_CAPACITY.* fatal=false/u);
  const [failed, published] = api.getState().logs.results;
  assert.match(failed.text, /^publish t failed \(8 of 40 copies\): /u);
  assert.equal(published.text, 'published t at QoS 1: PUBACK (0x10, No matching subscribers) (32 of 40 copies)');
  assert.equal((await api.publish({ topic: 'playground/refused' })).ok, false);
  const failures = api.getState().logs.results.slice(0, 2);
  assert.ok(failures.some((entry) => /failed \(32 of 40 copies\): .*ERR_MQTT_REFUSED/u.test(entry.text)));
  assert.ok(failures.some((entry) => /failed \(8 of 40 copies\): .*ERR_MQTT_CAPACITY/u.test(entry.text)));
  assert.deepEqual(await api.publish({ topic: 't', wait: true }), { ok: true, topic: 't', qos: 1 });
  for (const copies of [0, 1001, 1.5, Number.NaN]) assert.equal((await api.publish({ copies })).ok, false);
  await api.disconnect();
});

await test('an invalid connection option stops the client with a code and leaves the page usable', async () => {
  const api = createPlayground();
  for (const patch of [{ receiveMaximum: 0 }, { receiveMaximum: 16, keepAlive: Number.NaN }]) {
    api.setFields(patch);
    api.connect();
    const state = await waitForState(api, ({ connectionState }) => connectionState === 'idle');
    assert.match(state.logs.reconnects[0]?.text ?? '', /^stopped: fatal ERR_MQTT_INVALID_ARGUMENT/u);
  }
  api.setKeepAlive(0);
  api.connect();
  await waitForState(api, (state) => state.connectionState === 'connected');
  await api.disconnect();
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
  api.setReceiveMaximum(1);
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

await test('the handler limit must fit the receive window and applies to the next connection', async () => {
  const api = createPlayground();
  assert.equal(api.getState().fields.concurrency, 1);
  api.setConcurrency(0);
  assert.equal(api.connect(), false);
  assert.match(api.getState().status.text, /ERR_MQTT_INVALID_ARGUMENT/u);
  api.setFields({ concurrency: 4, receiveMaximum: 2 });
  api.connect();
  const stopped = await waitForState(api, (state) => state.connectionState === 'idle');
  assert.match(stopped.logs.reconnects[0].text, /ERR_MQTT_INVALID_ARGUMENT/u);
  api.setReceiveMaximum(8);
  api.connect();
  await waitForState(api, (state) => state.connectionState === 'connected');
  await api.subscribe({ qos: 2 });
  await api.publish({ qos: 2, copies: 4 });
  await waitForState(api, (state) => state.logs.messages.length === 4);
  await api.disconnect();
});

await test('one subscribeMany() call subscribes to each filter in the field separated by spaces', async () => {
  const api = createPlayground();
  api.connect();
  await waitForState(api, (state) => state.connectionState === 'connected');
  api.setFilter('many/a many/b');
  assert.deepEqual(await api.subscribeMany(), [
    { ok: true, filter: 'many/a', grantedQos: 0 },
    { ok: true, filter: 'many/b', grantedQos: 0 },
  ]);
  api.setFilter('playground/#');
  await api.publish({ topic: 'many/b', payload: 'b' });
  await waitForState(api, (state) => state.logs.messages.length > 0);
  assert.equal(api.getState().logs.messages[0].text, 'many/b [QoS 0] b');
  // The scripted broker supports no shared subscriptions, so the call sends nothing and every filter fails.
  const refused = await api.subscribeMany(['many/c', '$share/group/c']);
  assert.deepEqual(
    refused.map((outcome) => outcome.ok),
    [false, false],
  );
  // The results name the filters of the call, also when the caller changes its array afterwards.
  const changing = ['many/d', '$share/group/d'];
  const pending = api.subscribeMany(changing);
  changing.splice(0, 2, 'other');
  assert.deepEqual(
    (await pending).map((outcome) => outcome.filter),
    ['many/d', '$share/group/d'],
  );
  // With a handler of its own each filter has its own SUBSCRIBE, so the valid ones are subscribed although the call fails.
  api.setOwnHandler(true);
  const partial = await api.subscribeMany(['many/first', 'bad/#/filter', 'many/last']);
  assert.deepEqual(
    partial.map((outcome) => outcome.ok),
    [false, false, false],
  );
  assert.match(api.getState().logs.results[0].text, /the other filters can be subscribed anyway\.$/u);
  api.setOwnHandler(false);
  await api.publish({ topic: 'many/last', payload: 'last' });
  await waitForState(api, (state) => state.logs.messages.some((entry) => entry.text.startsWith('many/last')));
  await api.disconnect();
});
