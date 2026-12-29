import type { ReadonlyDeep } from '../../src/util/bytes.js';
import type { ByteClientOptions, ReconnectingClient, ReconnectOptions } from 'durable-mqtt';
import type { SessionFile } from 'durable-mqtt/session-file';
import type { Outbox, OutboxResult } from 'durable-mqtt/outbox';

type Log = (...fields: readonly unknown[]) => void;
interface Suite {
  readonly phase: string;
  readonly role: string;
  readonly ports: Readonly<Record<string, number>>;
  readonly report: (fields: readonly unknown[]) => void;
  readonly ready: () => void;
  readonly onWake: (listener: () => void) => void;
  readonly install: (client: Pick<ReconnectingClient, 'retryNow' | 'status' | 'currentSession'>) => () => Promise<void>;
  readonly create: (
    address: string,
    port: number,
    options: ReadonlyDeep<ByteClientOptions>,
    policy: ReadonlyDeep<ReconnectOptions>,
  ) => ReconnectingClient;
  readonly store?: (id: string, results: (page: readonly OutboxResult[]) => void) => Promise<SessionFile | Outbox>;
  readonly compare: (url: string, id: string, connected: () => void, log: Log) => () => Promise<void>;
}

async function wait(ms: number): Promise<void> {
  await new Promise<void>((resolve) => {
    setTimeout(resolve, ms);
  });
}

// All clients share the guest's sleep. The wall clock gap lets the test proceed even without a resume notification.
export async function exercise(suite: Suite): Promise<void> {
  const { phase, role } = suite;
  const woke = Promise.withResolvers<void>();
  let tick = Date.now();
  const interval = setInterval(() => {
    const now = Date.now();
    if (now - tick > 1200) {
      clearInterval(interval);
      woke.resolve();
    }
    tick = now;
  }, 20);
  const clients = await Promise.all(
    Object.entries(suite.ports).map(async ([name, port]) => {
      const id = role + '-' + name;
      const topic = 'lab/' + id;
      const log: Log = (...fields) => {
        suite.report([Date.now(), id, ...fields]);
      };
      const setup = Promise.withResolvers<void>();
      const reconnected = Promise.withResolvers<void>();
      let generation = 0;
      function connected(...rest: readonly unknown[]): void {
        log('connected', ++generation, ...rest);
        if (generation === 1 && !['retry', 'opening'].includes(name)) setup.resolve();
        else reconnected.resolve();
      }
      const host = '10.0.2.2';
      if (name.endsWith('mqtt')) {
        const finish = suite.compare((role === 'page' ? 'ws://' : 'mqtt://') + host + ':' + String(port), id, connected, log);
        await setup.promise;
        return async () => {
          await reconnected.promise;
          await finish();
          log('verified');
        };
      }
      const state = await suite.store?.(id, (results) => {
        for (const result of results) log('result', result.id, result.kind);
      });
      const incoming = 'handler/' + id;
      let deliveries = 0;
      const client = suite.create(
        host,
        port,
        {
          clientId: id,
          ...(phase === 'defaults' ? {} : { keepAlive: 6, timeoutMs: 2000, connectTimeoutMs: 3000 }),
          sessionExpiryInterval: 300,
          sessionState: state,
          onDiagnostic(e) {
            if (e.kind === 'packet') {
              log(e.direction, e.command);
              if (name === 'opening' && e.command === 'connect') setup.resolve();
            }
          },
          onSessionEnd(e) {
            log('end', e.kind, e.kind === 'error' ? e.uncertain?.length : undefined);
          },
          async onMessage(message) {
            const n = ++deliveries;
            log('start', n, new TextDecoder().decode(message.payload), message.dup);
            setup.resolve();
            if (n === 1) {
              await woke.promise;
              await wait(100);
            }
            log('finish', n);
          },
        },
        {
          resume: true,
          ...(phase === 'defaults' ? {} : { random: () => 0, initialDelayMs: name === 'retry' ? 6000 : 1000 }),
          subscriptions: name === 'handler' ? [{ topic: incoming, qos: 1 }] : [],
          onReconnect(e) {
            if (e.kind === 'connected') connected(e.resumed, e.resent?.length, e.dropped?.length);
            else if (e.kind === 'retrying') log(e.kind, e.error.message, e.delayMs);
            else log(e.kind);
            if (name === 'retry' && e.kind === 'retrying') setup.resolve();
          },
        },
      );
      const wake = suite.install(client);
      suite.onWake(() => {
        log('resume', client.status().state);
        if (!name.endsWith('plain')) void wake();
      });
      if (name === 'handler') {
        const session = await client.session();
        await session.publish(incoming, 'running', { qos: 1 });
        while (deliveries === 0) await wait(10);
      } else await setup.promise;
      async function send(payload: string): Promise<void> {
        if (state !== undefined && 'add' in state && name === 'offline') {
          await state.add(topic, payload, { id: payload });
          log('committed', payload);
          return;
        }
        const session = await client.session();
        await session.publish(topic, payload, { qos: 1 }).then(
          () => {
            log('accepted', payload);
          },
          () => {
            log('rejected', payload);
          },
        );
      }
      if (['publish', 'offline'].includes(name)) void send('before');
      return async () => {
        await woke.promise;
        if (name === 'offline') void send('offline');
        if (phase !== 'short') await reconnected.promise;
        if (state !== undefined && 'drain' in state) await state.drain();
        await send('after');
        if (state !== undefined && 'drain' in state) await state.drain();
        await wait(500);
        log('verified', client.status().state);
        await client.disconnect();
        await state?.close();
      };
    }),
  );
  suite.ready();
  await Promise.all(clients.map(async (finish) => finish()));
}
