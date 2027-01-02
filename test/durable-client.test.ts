import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { afterEach, beforeEach, expect, test } from 'vitest';
import { openOutbox } from '../src/outbox.js';
import { createTransportClient, type ByteClientOptions } from '../src/portableClient.js';
import { createDurableClient, openSessionFile } from '../src/sessionFileEntry.js';
import { createSessionState } from '../src/sessionState.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { acknowledge, exchangeBroker, type ExchangeScript } from './experiments/exchange-broker.js';

let directory: string;

beforeEach(async () => {
  directory = await mkdtemp(join(tmpdir(), 'mqtt-durable-'));
});

afterEach(async () => {
  await rm(directory, { recursive: true, force: true });
});

/** A broker that resumes when a CONNECT has Clean Start false, and the factory for it. */
function start(script: Readonly<ExchangeScript> = {}, resumes = true) {
  const peer = exchangeBroker({ connack: () => ({ sessionPresent: resumes }), ...script });
  return {
    peer,
    create: (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
    connect: (index: number) => peer.connection(index).packets[0],
  };
}

test('a new file starts a session and the next process continues it', async () => {
  const path = join(directory, 'state.db');
  const first = await openSessionFile(path);
  const before = start({}, false);
  const client = createDurableClient(before.create, first, { clientId: 'meter-7' });
  const session = await client.session();
  expect(before.connect(0)).toMatchObject({ cmd: 'connect', clientId: 'meter-7', cleanStart: true, sessionExpiryInterval: 86_400 });
  const lost = session.publish('meter/7', '21.5', { qos: 1 }).catch((error: unknown) => error);
  await client.disconnect({ drain: false });
  await lost;
  await first.close();

  const second = await openSessionFile(path);
  const after = start({ answer: acknowledge });
  const next = createDurableClient(after.create, second, { clientId: 'meter-7', sessionExpiryInterval: 60 });
  await next.session();
  expect(after.connect(0)).toMatchObject({ cmd: 'connect', cleanStart: false, sessionExpiryInterval: 60 });
  expect(after.peer.sent(0)).toEqual(['publish meter/7 qos 1 id 1 dup']);
  await next.disconnect();
  await second.close();
});

test('it sends what an outbox saved while the client was offline', async () => {
  const results: string[] = [];
  const box = await openOutbox(join(directory, 'outbox.db'), {
    onResults(page) {
      for (const { id, kind } of page) results.push(`${id} ${kind}`);
    },
  });
  await box.add('meter/7', '21.5', { id: 'reading-1' });
  const { create, connect } = start({ answer: acknowledge }, false);
  const client = createDurableClient(create, box, { clientId: 'meter-7' });
  await box.drain();
  expect(connect(0)).toMatchObject({ cleanStart: true });
  expect(results).toEqual(['reading-1 accepted']);
  await client.disconnect();
  await box.close();
});

test('each attempt reads the options again and keeps those of a class', async () => {
  const file = await openSessionFile(join(directory, 'state.db'));
  const { create, connect, peer } = start({ connack: (connection) => ({ sessionPresent: connection > 1 }) });
  let logins = 0;
  class Login {
    readonly clientId = 'meter-7';

    get username(): string {
      return `login ${++logins}`;
    }
  }
  const connected: boolean[] = [];
  class Policy {
    readonly initialDelayMs = 0;

    onReconnect(event: Readonly<{ kind: string }>): void {
      if (event.kind === 'connected') connected.push(true);
    }
  }
  const client = createDurableClient(create, file, new Login(), new Policy());
  await client.session();
  peer.connection(0).end();
  await Promise.resolve();
  await client.session();
  expect([connect(0), connect(1)]).toMatchObject([
    { username: 'login 1', cleanStart: true },
    { username: 'login 2', cleanStart: false },
  ]);
  expect(connected).toEqual([true, true]);
  await client.disconnect();
  await file.close();
});

test('a session that the broker accepted survives a connection that ends before connect() resolved', async () => {
  const path = join(directory, 'state.db');
  const file = await openSessionFile(path);
  const { create, connect, peer } = start({
    connack: (connection) => ({ sessionPresent: connection > 1 }),
    // The broker subscribed the client by itself and queued this message while the client was away.
    answer: ({ cmd }, connection) =>
      cmd === 'connect' && connection > 1
        ? [{ cmd: 'publish', topic: 'assigned', payload: 'queued', qos: 1, messageId: 1 }]
        : undefined,
  });
  const handled = Promise.withResolvers<string>();
  let active = 0;
  const client = createDurableClient(
    create,
    file,
    {
      clientId: 'meter-7',
      onMessage: ({ topic }) => {
        handled.resolve(topic);
      },
      onDiagnostic: ({ kind, state }: Readonly<{ kind: string; state?: string }>) => {
        if (kind === 'connection' && state === 'active' && ++active === 1) peer.connection(0).end();
      },
    },
    { initialDelayMs: 0 },
  );
  await expect(client.currentSession()).rejects.toMatchObject({ fatal: true });
  expect(await handled.promise).toBe('assigned');
  expect([connect(0), connect(1)]).toMatchObject([{ cleanStart: true }, { cleanStart: false }]);
  await client.disconnect();
  await file.close();
});

test('a reset whose CONNACK never arrived asks for Clean Start again', async () => {
  const path = join(directory, 'state.db');
  const first = await openSessionFile(path);
  const before = start({}, false);
  const client = createDurableClient(before.create, first, { clientId: 'meter-7' });
  await client.session();
  await client.disconnect();
  await first.close();

  const second = await openSessionFile(path);
  const after = start({
    connack: () => ({ sessionPresent: false }),
    answer: ({ cmd }, connection) => {
      // The broker answers one microtask later, so this connection ends before its CONNACK.
      if (cmd === 'connect' && connection === 1) after.peer.connection(0).end();
      return undefined;
    },
  });
  const next = createDurableClient(after.create, second, { clientId: 'meter-7' }, { initialDelayMs: 0 });
  next.resetSession();
  await next.session();
  expect([after.connect(0), after.connect(1)]).toMatchObject([{ cleanStart: true }, { cleanStart: true }]);
  await next.disconnect();
  await second.close();
});

test('resetSession() before the first attempt replaces the stored session', async () => {
  const path = join(directory, 'state.db');
  const first = await openSessionFile(path);
  const before = start({}, false);
  const client = createDurableClient(before.create, first, { clientId: 'meter-7' });
  await client.session();
  await client.disconnect();
  await first.close();

  const second = await openSessionFile(path);
  const after = start({}, false);
  const next = createDurableClient(after.create, second, { clientId: 'meter-7' });
  next.resetSession();
  await next.session();
  expect(after.connect(0)).toMatchObject({ cleanStart: true });
  await next.disconnect();
  await second.close();
});

test('it rejects the options that it sets itself and a state without a file', async () => {
  const file = await openSessionFile(join(directory, 'state.db'));
  const { create, peer } = start();
  const code = 'ERR_MQTT_INVALID_ARGUMENT';
  // @ts-expect-error The function passes the file.
  expect(() => createDurableClient(create, file, { clientId: 'a', sessionState: file })).toThrow(
    expect.objectContaining({ code, message: 'createDurableClient sets sessionState itself' }),
  );
  // @ts-expect-error A fixed Clean Start would discard the session in every run.
  expect(() => createDurableClient(create, file, { clientId: 'a', cleanStart: true })).toThrow(
    'createDurableClient sets cleanStart itself',
  );
  // @ts-expect-error Without `resume` the file would be of no use.
  expect(() => createDurableClient(create, file, { clientId: 'a' }, { resume: false })).toThrow(
    'createDurableClient sets resume itself',
  );
  expect(() => createDurableClient(create, file, { clientId: '' })).toThrow('createDurableClient needs a clientId');
  expect(() => createDurableClient(create, file, { clientId: 'a', sessionExpiryInterval: 0 })).toThrow('sessionExpiryInterval');
  // @ts-expect-error A state in memory does not survive the process.
  expect(() => createDurableClient(create, createSessionState(), { clientId: 'a' })).toThrow('needs the file');
  expect(peer.connections).toEqual([]);
  await file.close();
});
