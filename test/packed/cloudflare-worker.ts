// The Worker that cloudflare.ts bundles and runs. Each path is one check, and its answer is JSON.
import { createTcpClient, type ClientFactory, type ClientSession } from 'durable-mqtt';
import { createBrowserClient } from 'durable-mqtt/browser';

/** The part of a request that this Worker reads. */
interface Question {
  readonly url: string;
  readonly headers: { readonly has: (name: string) => boolean };
}

interface Bindings {
  readonly TCP_PORT: number;
  readonly TLS_PORT: number;
  readonly WS_PORT: number;
  readonly RELAY: { readonly getByName: (name: string) => { readonly fetch: (request: Question) => Promise<Response> } };
}

/** Send one message at each QoS and return what came back. */
async function echo(create: (clientId: string, receive: (payload: string) => void) => ClientFactory): Promise<string[]> {
  const clientId = `cloudflare-${crypto.randomUUID()}`;
  const received: string[] = [];
  const session = await create(clientId, (payload) => {
    received.push(payload);
  }).connect();
  try {
    await session.subscribe(clientId, { qos: 2 });
    for (const qos of [0, 1, 2] as const) await session.publish(clientId, `qos ${qos}`, { qos });
    // The answer to the ping follows every message that the broker sent before.
    await session.ping();
    // The burst crosses two 4 KiB buffer boundaries before we await the writes.
    const topic = clientId + '/burst';
    const echoes: Uint8Array[] = [];
    await session.subscribe(topic, {
      onMessage({ payload }) {
        echoes.push(payload);
      },
    });
    const sent = Array.from({ length: 16 }, (_, index) =>
      Uint8Array.from({ length: 200 + 45 * index }, (_value, offset) => index + offset),
    );
    const writes = [];
    for (const payload of sent) writes.push(session.publish(topic, payload));
    await Promise.all(writes);
    await session.ping();
    if (echoes.length !== sent.length) throw new Error('Wrong number of burst echoes');
    for (const [index, expected] of sent.entries()) {
      const actual = echoes[index];
      if (actual?.length !== expected.length || expected.some((byte, offset) => actual[offset] !== byte))
        throw new Error('Wrong burst echo at index ' + String(index));
    }
  } finally {
    await session.disconnect();
  }
  return received;
}

/** `connected`, or the error that an attempt over TLS ends with. */
async function outcome(options: Readonly<{ host?: string; tls?: Readonly<{ ca?: string }> }>, env: Bindings): Promise<unknown> {
  try {
    const session = await createTcpClient({
      host: 'localhost',
      port: env.TLS_PORT,
      tls: {},
      clientId: 'outcome',
      ...options,
    }).connect();
    await session.disconnect();
    return 'connected';
  } catch (error) {
    return error instanceof Error && 'code' in error ? error.code : String(error);
  }
}

async function answer(request: Question, env: Bindings): Promise<Response> {
  const path = new URL(request.url).pathname;
  switch (path) {
    case '/tcp':
    case '/tls':
      return Response.json(
        await echo((clientId, receive) =>
          createTcpClient({
            ...(path === '/tls' ? { host: 'localhost', port: env.TLS_PORT, tls: {} } : { host: '127.0.0.1', port: env.TCP_PORT }),
            clientId,
            onMessage({ payload }) {
              receive(payload.toString());
            },
          }),
        ),
      );
    case '/websocket':
      return Response.json(
        await echo((clientId, receive) =>
          createBrowserClient({
            url: `ws://127.0.0.1:${env.WS_PORT}/mqtt`,
            clientId,
            onMessage({ payload }) {
              receive(new TextDecoder().decode(payload));
            },
          }),
        ),
      );
    case '/wrong-host':
      // The certificate names localhost and not the address.
      return Response.json(await outcome({ host: '127.0.0.1' }, env));
    case '/ca':
      return Response.json(await outcome({ tls: { ca: 'mine' } }, env));
    default:
      return new Response('No such check', { status: 404 });
  }
}

export class Relay {
  readonly #env: Bindings;
  readonly #received: string[] = [];
  #session: Promise<ClientSession> | undefined;

  constructor(_context: unknown, env: Bindings) {
    this.#env = env;
  }

  async fetch(request: Question): Promise<Response> {
    return new URL(request.url).pathname === '/kept' ? this.#publishAgain() : answer(request, this.#env);
  }

  /** Uses one session for all requests and answers with every message that came back on it. */
  async #publishAgain(): Promise<Response> {
    this.#session ??= this.#open();
    const session = await this.#session;
    await session.publish('cloudflare/kept', `message ${this.#received.length + 1}`, { qos: 1 });
    await session.ping();
    return Response.json(this.#received);
  }

  async #open(): Promise<ClientSession> {
    const session = await createTcpClient({
      host: '127.0.0.1',
      port: this.#env.TCP_PORT,
      clientId: 'kept',
      onMessage: ({ payload }) => {
        this.#received.push(payload.toString());
      },
    }).connect();
    await session.subscribe('cloudflare/kept', { qos: 1 });
    return session;
  }
}

export default {
  async fetch(request: Question, env: Bindings): Promise<Response> {
    if (!request.headers.has('x-object')) return answer(request, env);
    return env.RELAY.getByName('relay').fetch(request);
  },
};
