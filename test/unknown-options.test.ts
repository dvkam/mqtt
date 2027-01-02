import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { expect, test, vi } from 'vitest';
import { batch, type BatchOptions } from '../src/batch.js';
import { createBrowserClient, watchPageLifecycle } from '../src/browser.js';
import { createReconnectingClient, createTcpClient, createTransportClient, type ByteTransport } from '../src/index.js';
import { openOutbox } from '../src/outbox.js';
import { createRequester, respond } from '../src/request.js';
import { scram } from '../src/scram.js';
import { openSessionFile } from '../src/sessionFile.js';
import { subscribeMany } from '../src/subscribeMany.js';
import { checkOptionNames } from '../src/util/knownOptions.js';
import { createWebSocketClient } from '../src/ws.js';
import { acknowledge, exchangeBroker } from './experiments/exchange-broker.js';

const unknown = (name: string, kind = 'client') => ({
  code: 'ERR_MQTT_INVALID_ARGUMENT',
  message: `Unknown MQTT ${kind} option "${name}"`,
});

/** Open nothing, so that a check that passes ends in this error. */
function refusing() {
  const open = vi.fn<ByteTransport['open']>(() => {
    throw new Error('opened');
  });
  return { open, transport: { name: 'probe', open } };
}

const clients = {
  TCP: (extra: object) => createTcpClient({ host: '127.0.0.1', port: 1, clientId: 'unknown', ...extra }),
  WebSocket: (extra: object) => createWebSocketClient({ url: 'ws://127.0.0.1:1', clientId: 'unknown', ...extra }),
  browser: (extra: object) => createBrowserClient({ url: 'ws://127.0.0.1:1', clientId: 'unknown', ...extra }),
  transport: (extra: object) => createTransportClient(refusing().transport, { clientId: 'unknown', ...extra }),
};

test.each(Object.entries(clients))('the %s client names an option that it does not know', async (_kind, create) => {
  await expect(create({ keepalive: 30 }).connect()).rejects.toMatchObject(unknown('keepalive'));
  await expect(create({ keepalive: null }).connect()).rejects.toMatchObject(unknown('keepalive'));
});

test.each([
  ['browser', 'tls', {}],
  ['browser', 'ca', 'certificate'],
  ['browser', 'headers', {}],
  ['TCP', 'url', 'ws://127.0.0.1:1'],
  ['WebSocket', 'host', '127.0.0.1'],
  ['transport', 'host', '127.0.0.1'],
] as const)('the %s client rejects %s, which only another client takes', async (kind, name, value) => {
  await expect(clients[kind]({ [name]: value }).connect()).rejects.toMatchObject(unknown(name));
});

test('the check comes before the transport opens', async () => {
  const { open, transport } = refusing();
  const options = { clientId: 'unknown', reconnectPeriod: 1000 };
  await expect(createTransportClient(transport, options).connect()).rejects.toMatchObject(unknown('reconnectPeriod'));
  expect(open).not.toHaveBeenCalled();
});

test('an unknown name with the value undefined is ignored', async () => {
  const { open, transport } = refusing();
  const options = { clientId: 'unknown', reconnectPeriod: undefined };
  await expect(createTransportClient(transport, options).connect()).rejects.toThrow('opened');
  expect(open).toHaveBeenCalledOnce();
});

test('a TLS setting beside the URL of a WebSocket gets its own advice', async () => {
  await expect(clients.WebSocket({ ca: 'certificate' }).connect()).rejects.toThrow('Move WebSocket option ca into tls');
});

test.each(['TCP', 'WebSocket'] as const)('the %s client checks the names inside tls', async (kind) => {
  const secure = kind === 'TCP' ? {} : { url: 'wss://127.0.0.1:1' };
  const attempt = async (tls: unknown) => clients[kind]({ ...secure, tls }).connect();
  await expect(attempt({ rejectUnauthorized: false })).rejects.toMatchObject(unknown('rejectUnauthorized', 'tls'));
  await expect(attempt({ checkServerIdentity: () => undefined })).rejects.toMatchObject(unknown('checkServerIdentity', 'tls'));
  for (const tls of [true, null])
    await expect(attempt(tls)).rejects.toMatchObject({
      code: 'ERR_MQTT_INVALID_ARGUMENT',
      message: 'MQTT tls options must be an object',
    });
});

test('the reconnecting client throws for an option that it does not know', () => {
  const create = vi.fn<() => never>();
  const reconnect = { maxAttempts: 3, reconnectPeriod: 1000 };
  expect(() => createReconnectingClient(create, { clientId: 'unknown' }, reconnect)).toThrow(
    expect.objectContaining(unknown('reconnectPeriod', 'reconnect')),
  );
  expect(create).not.toHaveBeenCalled();
});

/** Call a function as JavaScript can, without the types of its parameters. */
function invoke(target: (...given: never) => unknown, ...given: readonly unknown[]): unknown {
  const result: unknown = Reflect.apply(target, undefined, given);
  return result;
}

test.each([5, 'fast', true])('the options %j are an error, because they are not an object', async (value) => {
  const wrong: unknown = value;
  const create = vi.fn<() => never>();
  const error = (kind: string) => ({ code: 'ERR_MQTT_INVALID_ARGUMENT', message: `MQTT ${kind} options must be an object` });
  expect(() => {
    Reflect.apply(createReconnectingClient, undefined, [create, { clientId: 'unknown' }, wrong]);
  }).toThrow(expect.objectContaining(error('reconnect')));
  const client = createReconnectingClient(create, { clientId: 'unknown' });
  const requester = createRequester(client, { replyTopic: 'replies' });
  const session = await createTransportClient(exchangeBroker().transport, { clientId: 'session' }).connect();
  const path = join(tmpdir(), 'never-opened', 'state.db');
  const calls: readonly (readonly [kind: string, call: () => unknown])[] = [
    ['request', () => invoke(requester.request, 'q', 'x', wrong)],
    ['subscribe', () => invoke(session.subscribe.bind(session), 'a', wrong)],
    ['subscribe', () => invoke(subscribeMany, session, ['a', 'b'], wrong)],
    ['disconnect', () => invoke(session.disconnect.bind(session), wrong)],
    ['disconnect', () => invoke(client.disconnect.bind(client), wrong)],
    ['session file', () => invoke(openSessionFile, path, wrong)],
    ['page lifecycle', () => invoke(watchPageLifecycle, client, wrong)],
  ];
  for (const [kind, call] of calls) await expect(Promise.try(call)).rejects.toMatchObject(error(kind));
  expect(session.status().state).toBe('active');
  await session.disconnect();
  await client.disconnect();
});

test('null counts as no options where no option can get lost', async () => {
  const create = vi.fn<() => never>();
  const client = createReconnectingClient(create, { clientId: 'unknown' });
  const session = await createTransportClient(exchangeBroker().transport, { clientId: 'session' }).connect();
  expect(invoke(watchPageLifecycle, client, null)).toBeTypeOf('function');
  await invoke(subscribeMany, session, ['a', 'b'], null);
  await invoke(client.disconnect.bind(client), null);
  await invoke(session.disconnect.bind(session), null);
  expect(session.status().state).toBe('ended');
  const directory = await mkdtemp(join(tmpdir(), 'mqtt-null-'));
  try {
    // The path is in a directory that does not exist, so the store reports the path and not the options.
    const path = join(directory, 'missing', 'state.db');
    await expect(invoke(openSessionFile, path, null)).rejects.toMatchObject({ code: 'ERR_MQTT_SESSION_STORE' });
  } finally {
    await rm(directory, { recursive: true });
  }
});

test('a wrong client option stops the reconnecting client at the first attempt', async () => {
  const { open, transport } = refusing();
  const options = { clientId: 'unknown', keepalive: 30 };
  const client = createReconnectingClient((given: Readonly<typeof options>) => createTransportClient(transport, given), options);
  await expect(client.session()).rejects.toMatchObject(unknown('keepalive'));
  expect(client.status()).toMatchObject({ state: 'stopped' });
  expect(open).not.toHaveBeenCalled();
});

test('the getters and methods of a class count as names', async () => {
  class Config {
    readonly clientId = 'unknown';
    get keepalive(): number {
      return 30;
    }
  }
  class Policy {
    readonly maxAttempts = 3;
    get reconnectPeriod(): number {
      return 1000;
    }
  }
  const { open, transport } = refusing();
  const hidden = Object.defineProperty({ clientId: 'unknown' }, 'keepalive', { value: 30 });
  await expect(createTransportClient(transport, new Config()).connect()).rejects.toMatchObject(unknown('keepalive'));
  await expect(createTransportClient(transport, hidden).connect()).rejects.toMatchObject(unknown('keepalive'));
  expect(() => createReconnectingClient(vi.fn<() => never>(), { clientId: 'unknown' }, new Policy())).toThrow(
    expect.objectContaining(unknown('reconnectPeriod', 'reconnect')),
  );
  expect(open).not.toHaveBeenCalled();
});

test('the check does not read a known getter of a class', async () => {
  const { open, transport } = refusing();
  const read = vi.fn<(name: string) => void>();
  class Config {
    readonly clientId = 'known';
    get onDiagnostic(): undefined {
      read('onDiagnostic');
      return undefined;
    }
  }
  checkOptionNames(new Config(), 'test', { clientId: 0, onDiagnostic: 0 });
  expect(read).not.toHaveBeenCalled();
  await expect(createTransportClient(transport, new Config()).connect()).rejects.toThrow('opened');
  expect(open).toHaveBeenCalledOnce();
});

test('a getter that returns undefined counts as not given, directly and in a reconnecting client', async () => {
  class Shared {
    readonly clientId = 'shared';
    get tls(): undefined {
      return undefined;
    }
  }
  const { open, transport } = refusing();
  await expect(createTransportClient(transport, new Shared()).connect()).rejects.toThrow('opened');
  const client = createReconnectingClient(
    (given: Readonly<{ clientId: string }>) => createTransportClient(transport, given),
    new Shared(),
    { maxAttempts: 1 },
  );
  await expect(client.session()).rejects.toThrow('opened');
  expect(open).toHaveBeenCalledTimes(2);
});

test('the check ignores symbols and a name that an own undefined hides', () => {
  class Shared {
    readonly clientId = 'shared';
    get keepalive(): number {
      return 30;
    }
  }
  const check = (options: Readonly<Shared>) => () => {
    checkOptionNames(options, 'test', { clientId: 0 });
  };
  expect(check(new Shared())).toThrow('keepalive');
  const hiding = Object.defineProperty(new Shared(), 'keepalive', { value: undefined });
  expect(check(Object.assign(hiding, { [Symbol('own')]: 1 }))).not.toThrow();
});

test('the check reads an unknown getter once, also when a subclass overrides it', () => {
  const read = vi.fn<() => number | undefined>().mockReturnValueOnce(undefined).mockReturnValue(1);
  class Config {
    get extra(): number | undefined {
      return read();
    }
  }
  class Changed extends Config {
    override get extra(): number | undefined {
      return read();
    }
  }
  checkOptionNames(new Changed(), 'test', { clientId: 0 });
  expect(read).toHaveBeenCalledOnce();
});

test('the error escapes control characters and cuts a long name', () => {
  expect(() => {
    checkOptionNames({ 'a\n\u001b[31m': 1 }, 'test', {});
  }).toThrow('Unknown MQTT test option "a\\n\\u001b[31m"');
  expect(() => {
    checkOptionNames({ ['x'.repeat(1000)]: 1 }, 'test', {});
  }).toThrow(new RegExp(`"x{64}"$`, 'u'));
});

test('the calls of an open session name an option that they do not know and send nothing', async () => {
  const peer = exchangeBroker({ answer: acknowledge });
  const client = await createTransportClient(peer.transport, { clientId: 'session' }).connect();
  const requester = createRequester(client, { replyTopic: 'replies' });
  const extra = { typo: 1 };
  const calls: readonly (readonly [kind: string, call: () => unknown])[] = [
    ['subscribe', async () => client.subscribe('a', { qos: 0, ...extra })],
    ['subscribe', async () => subscribeMany(client, ['a', 'b'], { qos: 0, ...extra })],
    ['disconnect', async () => client.disconnect({ drain: false, ...extra })],
    ['requester', () => createRequester(client, { replyTopic: 'r', ...extra })],
    ['request', async () => requester.request('q', 'x', { timeoutMs: 50, ...extra })],
    [
      'respond',
      () =>
        respond(
          () => client,
          () => 'x',
          { allow: () => true, onReplyError() {}, ...extra },
        ),
    ],
  ];
  const before = peer.sent(0).length;
  for (const [kind, call] of calls) await expect(Promise.try(call)).rejects.toMatchObject(unknown('typo', kind));
  expect(peer.sent(0)).toHaveLength(before);
  expect(client.status().state).toBe('active');
  await client.disconnect();
});

test('publish() takes a received message and every other name', async () => {
  const peer = exchangeBroker({ answer: acknowledge });
  const client = await createTransportClient(peer.transport, { clientId: 'forward' }).connect();
  const extra = {
    topic: 'a',
    payload: new Uint8Array(1),
    cmd: 'publish',
    qos: 0,
    dup: false,
    retain: false,
    properties: {},
  } as const;
  await expect(client.publish('b', 'x', extra)).resolves.toBeUndefined();
  await client.disconnect();
});

test('a wrong option of disconnect() leaves the reconnecting client connected', async () => {
  const peer = exchangeBroker({ answer: acknowledge });
  const client = createReconnectingClient(
    (options: Readonly<{ clientId: string }>) => createTransportClient(peer.transport, options),
    { clientId: 'typo' },
  );
  await client.session();
  const options = { drain: false, timeoutMs: 5 };
  await expect(client.disconnect(options)).rejects.toMatchObject(unknown('timeoutMs', 'disconnect'));
  for (const wrong of [{ drainTimeoutMs: 0 }, { drain: 0 }, { drain: 'false' }, { reasonCode: 1 }])
    await expect(Promise.resolve(Reflect.apply(client.disconnect.bind(client), undefined, [wrong]))).rejects.toMatchObject({
      code: 'ERR_MQTT_INVALID_ARGUMENT',
    });
  expect(client.status().state).toBe('connected');
  await client.disconnect();
});

test('the compiler reports an option that a call does not take', () => {
  const { maxItems, ...rest }: BatchOptions = { maxItems: 1 };
  // @ts-expect-error The list has no `maxWaitMs` and no `maxWaitingItems`.
  const names: Readonly<Record<keyof BatchOptions, 0>> = { maxItems: 0 };
  expect(() => {
    // @ts-expect-error The rest still has `maxWaitMs` and `maxWaitingItems`.
    checkOptionNames(rest, 'batch');
    checkOptionNames({ maxItems }, 'batch', names);
  }).not.toThrow();
});

test('the helpers and the entries of a list name an option that they do not know', () => {
  const extra = { typo: 1 };
  const create = vi.fn<() => never>();
  const calls: readonly (readonly [kind: string, call: () => unknown])[] = [
    ['subscription', () => createReconnectingClient(create, { clientId: 'x' }, { subscriptions: [{ topic: 'a', ...extra }] })],
    ['batch', () => batch({ maxItems: 2, ...extra }, async () => {})],
    ['scram', () => scram({ username: 'u', password: 'p', ...extra })],
    [
      'page lifecycle',
      () => watchPageLifecycle(createReconnectingClient(create, { clientId: 'x' }), { checkAfterMs: 0, ...extra }),
    ],
  ];
  for (const [kind, call] of calls) expect(call).toThrow(expect.objectContaining(unknown('typo', kind)));
});

test('a Will names an option that it does not know and takes undefined', async () => {
  const will = { topic: 'a', payload: 'x' };
  await expect(clients.transport({ will: { ...will, properties: {} } }).connect()).rejects.toMatchObject(
    unknown('properties', 'will'),
  );
  await expect(clients.transport({ will: { ...will, properties: undefined } }).connect()).rejects.toThrow('opened');
  const long = { ...will, ['x'.repeat(90)]: 1 };
  await expect(clients.transport({ will: long }).connect()).rejects.toMatchObject(unknown('x'.repeat(64), 'will'));
});

test('the session file and the outbox name an option that they do not know before they open the file', async () => {
  const directory = await mkdtemp(join(tmpdir(), 'mqtt-names-'));
  try {
    const extra = { typo: 1 };
    const path = join(directory, 'state.db');
    const entry = { topic: 'a', onMessage() {}, ...extra };
    await expect(openSessionFile(path, { handlers: [], ...extra })).rejects.toMatchObject(unknown('typo', 'session file'));
    await expect(openSessionFile(path, { handlers: [entry] })).rejects.toMatchObject(unknown('typo', 'session file handler'));
    await expect(openOutbox(path, { onResults() {}, ...extra })).rejects.toMatchObject(unknown('typo', 'outbox'));
    await expect(openOutbox(path, { onResults() {}, handlers: [entry] })).rejects.toMatchObject(
      unknown('typo', 'session file handler'),
    );
    expect(await readdir(directory)).toEqual([]);
    await using box = await openOutbox(path, { onResults() {} });
    await expect(box.add('a', 'x', { wait: true, ...extra })).rejects.toMatchObject(unknown('typo', 'outbox add'));
    await expect(box.drain({ signal: new AbortController().signal, ...extra })).rejects.toMatchObject(
      unknown('typo', 'outbox drain'),
    );
    expect(box.stats()).toMatchObject({ pendingAdds: 0, queued: 0 });
  } finally {
    await rm(directory, { recursive: true });
  }
});
