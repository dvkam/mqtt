import { createHash, createHmac, pbkdf2Sync, randomBytes } from 'node:crypto';
import { setTimeout as delay } from 'node:timers/promises';
import { afterEach, expect, test, vi } from 'vitest';
import { enhancedAuthentication } from '../src/auth.js';
import { encodePacket, PacketDecoder, type WirePacket } from '../src/codec.js';
import { createReconnectingClient, createTransportClient, type ByteTransport } from '../src/portableClient.js';
import { scram, type ScramOptions } from '../src/scram.js';
import type { ReadonlyBytes, ReadonlyDeep } from '../src/util/bytes.js';

afterEach(() => {
  vi.restoreAllMocks();
});

const encoder = new TextEncoder();
const decoder = new TextDecoder();
const login: ScramOptions = { username: 'user', password: 'pencil' };

type Message = 'first' | 'final';

interface BrokerOptions {
  readonly hash?: 'SHA-256' | 'SHA-512';
  readonly password?: string;
  readonly iterations?: number;
  readonly salt?: string;
  readonly serverNonce?: string;
  /** Changes a message of the broker before it leaves. */
  readonly change?: (kind: Message, text: string) => string | ReadonlyBytes | undefined;
  /** Sends the success without a challenge. */
  readonly skipChallenge?: boolean;
  readonly challenges?: number;
}

/** A broker with its own SCRAM server, written with node:crypto after RFC 5802 section 3. */
function scramBroker(options: BrokerOptions = {}) {
  const { hash = 'SHA-256', password = 'pencil', iterations = 4096, change = (_: Message, text: string) => text } = options;
  const { salt = randomBytes(16).toString('base64'), serverNonce = randomBytes(12).toString('base64'), challenges = 1 } = options;
  const digest = hash === 'SHA-256' ? 'sha256' : 'sha512';
  const hmac = (key: ReadonlyBytes, text: string) => createHmac(digest, Uint8Array.from(key)).update(text).digest();
  const authenticationMethod = 'SCRAM-' + hash;
  const salted = pbkdf2Sync(password, Buffer.from(salt, 'base64'), iterations, hash === 'SHA-256' ? 32 : 64, digest);
  const storedKey = createHash(digest).update(hmac(salted, 'Client Key')).digest();
  const serverKey = hmac(salted, 'Server Key');
  /** What the clients sent as Authentication Data, and the DISCONNECT reasons. */
  const log: string[] = [];
  const connections: { end: () => void }[] = [];
  const transport: ByteTransport = {
    name: 'SCRAM broker',
    async open(inbound) {
      const packets = new PacketDecoder();
      let clientFirst = '';
      let serverFirst = '';
      let sent = 0;
      let opening = true;
      const reply = (packet: ReadonlyDeep<WirePacket>): void => {
        queueMicrotask(() => {
          inbound.bytes(encodePacket(packet));
        });
      };
      const succeed = (text: string): void => {
        const data = change('final', text);
        const authenticationData = typeof data === 'string' ? encoder.encode(data) : data;
        const fields = {
          reasonCode: 0 as const,
          authenticationMethod,
          ...(authenticationData === undefined ? {} : { authenticationData }),
        };
        reply(opening ? { cmd: 'connack', sessionPresent: false, ...fields } : { cmd: 'auth', ...fields });
        opening = false;
      };
      const challenge = (): void => {
        const data = change('first', serverFirst) ?? '';
        // Both sides sign the message as it was sent.
        if (typeof data === 'string') serverFirst = data;
        reply({
          cmd: 'auth',
          reasonCode: 0x18,
          authenticationMethod,
          authenticationData: typeof data === 'string' ? encoder.encode(data) : data,
        });
      };
      connections.push({
        end() {
          inbound.end();
        },
      });
      return Promise.resolve({
        bufferedBytes: 0,
        async close() {},
        async write(bytes: ReadonlyBytes) {
          await Promise.resolve();
          for (const packet of packets.push(bytes)) {
            if (packet.cmd === 'disconnect') log.push(`disconnect ${packet.reasonCode ?? 0}`);
            if (packet.cmd !== 'connect' && packet.cmd !== 'auth') continue;
            const text = decoder.decode(packet.authenticationData);
            log.push(text);
            if (packet.cmd === 'connect' || packet.reasonCode === 0x19) {
              clientFirst = text;
              sent = 1;
              serverFirst = `r=${/r=(.*)$/u.exec(text)?.[1] ?? ''}${serverNonce},s=${salt},i=${iterations}`;
              if (options.skipChallenge === true) succeed('v=' + Buffer.alloc(32).toString('base64'));
              else challenge();
              continue;
            }
            if (sent++ < challenges) {
              challenge();
              continue;
            }
            const [withoutProof = '', proof = ''] = text.split(',p=');
            const message = `${clientFirst.slice(3)},${serverFirst},${withoutProof}`;
            const signature = hmac(storedKey, message);
            const clientKey = Buffer.from(proof, 'base64').map((byte, index) => byte ^ (signature[index] ?? 0));
            if (createHash(digest).update(clientKey).digest().equals(storedKey))
              succeed('v=' + hmac(serverKey, message).toString('base64'));
            else if (opening) reply({ cmd: 'connack', sessionPresent: false, reasonCode: 0x87 });
            else reply({ cmd: 'disconnect', reasonCode: 0x87 });
          }
        },
      });
    },
  };
  return { transport, log, connections };
}

async function connect(options: ReadonlyDeep<BrokerOptions>, given: ScramOptions = login) {
  const broker = scramBroker(options);
  return createTransportClient(broker.transport, { clientId: 'c', keepAlive: 0, authentication: scram(given) }).connect();
}

test('sends the messages of the example in RFC 7677 section 3', async () => {
  vi.spyOn(globalThis, 'btoa').mockReturnValueOnce('rOprNGfwEbeRWgbNEkqO');
  const { transport, log } = scramBroker({ serverNonce: '%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0', salt: 'W22ZaJ0SNY7soEsUEjb6gQ==' });
  const session = await createTransportClient(transport, {
    clientId: 'c',
    keepAlive: 0,
    authentication: scram(login),
  }).connect();
  expect(session.connection.authenticationMethod).toBe('SCRAM-SHA-256');
  await session.disconnect();
  expect(log).toEqual([
    'n,,n=user,r=rOprNGfwEbeRWgbNEkqO',
    'c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=',
    'disconnect 0',
  ]);
});

test('logs in with SHA-512 and a user name with separators, and renews', async () => {
  const { transport, log } = scramBroker({ hash: 'SHA-512', password: 'a, b = 1' });
  const authentication = scram({ username: 'a,b=c', password: 'a, b = 1', hash: 'SHA-512' });
  const session = await createTransportClient(transport, { clientId: 'c', keepAlive: 0, authentication }).connect();
  await session.reauthenticate();
  await session.disconnect();
  expect(log).toHaveLength(5);
  expect(log[0]).toMatch(/^n,,n=a=2Cb=3Dc,r=[A-Za-z0-9+/]{24}$/u);
  expect(log[2]).toMatch(/^n,,n=a=2Cb=3Dc,r=/u);
  expect(log[2]).not.toBe(log[0]);
});

test('derives the keys once for the same salt and count', async () => {
  const derive = vi.spyOn(crypto.subtle, 'deriveKey');
  const { transport, connections } = scramBroker();
  const client = createReconnectingClient(
    (options: ReadonlyDeep<Parameters<typeof createTransportClient>[1]>) => createTransportClient(transport, options),
    { clientId: 'c', keepAlive: 0, authentication: scram(login) },
    { initialDelayMs: 0 },
  );
  await client.session();
  connections[0]?.end();
  await (await client.session()).ping().catch(() => {});
  await vi.waitFor(async () => {
    expect(connections).toHaveLength(2);
    await client.session();
  });
  await client.disconnect();
  expect(derive).toHaveBeenCalledTimes(1);
});

test('a broker that fails its proof does not fill the cache', async () => {
  const derive = vi.spyOn(crypto.subtle, 'deriveKey');
  const authentication = scram(login);
  let honest = false;
  const { transport } = scramBroker({
    change: (kind, text) => (kind === 'final' && !honest ? 'v=' + Buffer.alloc(32).toString('base64') : text),
  });
  const open = async () => createTransportClient(transport, { clientId: 'c', keepAlive: 0, authentication }).connect();
  await expect(open()).rejects.toMatchObject({ code: 'ERR_MQTT_AUTHENTICATION' });
  honest = true;
  // Two logins at once do not disturb each other.
  const sessions = await Promise.all([open(), open()]);
  sessions.push(await open());
  expect(derive).toHaveBeenCalledTimes(3);
  for (const session of sessions) await session.disconnect();
});

test('accepts the character 0x7f in the nonce, which EMQX sends', async () => {
  const session = await connect({ serverNonce: 'a\u007fb' });
  expect(session.connection.authenticationMethod).toBe('SCRAM-SHA-256');
  await session.disconnect();
});

test('a wrong password ends with the refusal of the broker', async () => {
  await expect(connect({ password: 'other' })).rejects.toMatchObject({ code: 'ERR_MQTT_REFUSED', reasonCode: 0x87 });
});

const malformed = 'The broker sent a malformed SCRAM message';
const unproven = 'The broker did not prove that it knows the SCRAM credentials';
type Change = readonly [name: string, kind: Message, change: (text: string) => string | ReadonlyBytes | undefined, message: string];
test.each<Change>([
  ['a foreign nonce', 'first', (text) => 'r=x' + text.slice(2), malformed],
  ['no nonce of its own', 'first', (text) => text.replace(/^(r=.{24})[^,]*/u, '$1'), malformed],
  ['a mandatory extension first', 'first', (text) => 'm=1,' + text, malformed],
  ['a mandatory extension last', 'first', (text) => text + ',m=1', malformed],
  ['no salt', 'first', (text) => text.replace(/,s=[^,]*/u, ''), malformed],
  ['an empty salt', 'first', (text) => text.replace(/,s=[^,]*/u, ',s='), malformed],
  ['a salt that is not canonical', 'first', (text) => text.replace(/,s=[^,]*/u, ',s=QUJDRB=='), malformed],
  ['a salt of a wrong length', 'first', (text) => text.replace(/,s=[^,]*/u, ',s=QUJDR'), malformed],
  ['a salt of one byte', 'first', (text) => text.replace(/,s=[^,]*/u, ',s=QQ=='), malformed],
  ['a second salt', 'first', (text) => text + ',s=QUJD', malformed],
  ['no iteration count', 'first', (text) => text.replace(/,i=.*/u, ''), malformed],
  ['a count with a leading zero', 'first', (text) => text.replace(/,i=/u, ',i=0'), malformed],
  ['bytes that are not UTF-8', 'first', (text) => Uint8Array.of(...encoder.encode(text + ',x='), 0xff), malformed],
  ['an empty challenge', 'first', () => '', malformed],
  [
    'too few iterations',
    'first',
    (text) => text.replace(/,i=.*/u, ',i=4095'),
    'The broker asked for 4095 SCRAM iterations, which is outside the limits',
  ],
  [
    'too many iterations',
    'first',
    (text) => text.replace(/,i=.*/u, ',i=1000001'),
    'The broker asked for 1000001 SCRAM iterations, which is outside the limits',
  ],
  ['another signature', 'final', () => 'v=' + Buffer.alloc(32).toString('base64'), unproven],
  [
    'a short signature',
    'final',
    (text) => 'v=' + Buffer.from(text.slice(2), 'base64').subarray(0, 16).toString('base64'),
    unproven,
  ],
  ['an error', 'final', () => 'e=other-error', malformed],
  ['an error after the signature', 'final', (text) => text + ',e=other-error', malformed],
  ['an empty signature', 'final', () => 'v=', malformed],
  ['no final message', 'final', () => undefined, malformed],
])('refuses %s in the %s message of the broker', async (_, kind, change, message) => {
  await expect(connect({ change: (current: Message, text) => (current === kind ? change(text) : text) })).rejects.toMatchObject({
    code: 'ERR_MQTT_AUTHENTICATION',
    fatal: true,
    message,
  });
});

test('ignores extensions that it does not know', async () => {
  const session = await connect({ change: (_, text) => text + ',x=1,Y=a=b' });
  expect(session.connection.authenticationMethod).toBe('SCRAM-SHA-256');
  await session.disconnect();
});

test.each([
  ['a success without a challenge', { skipChallenge: true }, unproven],
  ['a second challenge', { challenges: 2 }, 'The broker sent a second SCRAM challenge'],
])('refuses %s', async (_, options: BrokerOptions, message) => {
  await expect(connect(options)).rejects.toMatchObject({ code: 'ERR_MQTT_AUTHENTICATION', message });
});

test('an abort while the key is derived ends the connection, and no answer follows', async () => {
  const derivation = Promise.withResolvers<void>();
  const started = Promise.withResolvers<void>();
  const original = crypto.subtle.deriveKey.bind(crypto.subtle);
  vi.spyOn(crypto.subtle, 'deriveKey').mockImplementation(async (...given) => {
    started.resolve();
    await derivation.promise;
    return original(...given);
  });
  const { transport, log } = scramBroker();
  const abort = new AbortController();
  const sign = vi.spyOn(crypto.subtle, 'sign');
  const opening = createTransportClient(transport, {
    clientId: 'c',
    keepAlive: 0,
    signal: abort.signal,
    authentication: scram(login),
  }).connect();
  await started.promise;
  abort.abort();
  await expect(opening).rejects.toBe(abort.signal.reason);
  derivation.resolve();
  // The exchange ends with the import of the key that checks the signature of the broker.
  await vi.waitFor(() => {
    expect(sign).toHaveBeenCalledTimes(3);
  });
  await delay(20);
  expect(log.filter((entry) => entry.startsWith('c='))).toEqual([]);
});

test('an application cannot pass a changed failure through the client', async () => {
  const failure: unknown = await connect({ change: () => '' }).catch((error: unknown) => error);
  const provider = enhancedAuthentication({
    method: 'SCRAM-SHA-256',
    start: () => ({
      initial: {},
      challenge() {
        throw Object.assign(failure instanceof Error ? failure : new Error(), { message: 'secret' });
      },
      verify() {},
    }),
  });
  const { transport } = scramBroker();
  const second = createTransportClient(transport, { clientId: 'c', keepAlive: 0, authentication: provider }).connect();
  await expect(second).rejects.toThrow('MQTT authentication failed');
});

test('a failure of Web Crypto shows no detail', async () => {
  vi.spyOn(crypto.subtle, 'deriveKey').mockRejectedValue(new Error('detail'));
  await expect(connect({})).rejects.toMatchObject({ code: 'ERR_MQTT_AUTHENTICATION', message: 'MQTT authentication failed' });
});

test('refuses invalid options at once, without repeating a secret', () => {
  for (const options of [
    { username: '' },
    { password: '' },
    { password: 'tab\t' },
    { password: 'schlüssel' },
    { username: 'müller' },
    { hash: 'SHA-1' },
    { minIterations: 0 },
    { minIterations: 1.5 },
    { maxIterations: 4095 },
    { maxIterations: 2 ** 32 },
  ]) {
    const given = { ...login, ...options };
    // @ts-expect-error plain JavaScript can pass another hash.
    const attempt = (): unknown => scram(given);
    expect(attempt).toThrow(expect.objectContaining({ code: 'ERR_MQTT_INVALID_ARGUMENT' }));
    expect(attempt).not.toThrow(given.password || 'never');
  }
});

test('names crypto.subtle where the platform has none', () => {
  const missing: unknown = expect.objectContaining({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'SCRAM needs crypto.subtle. A browser has it only in a secure context, and React Native does not have it.',
  });
  // @ts-expect-error A browser leaves `subtle` out of an insecure page, and the types do not say so.
  const subtle = vi.spyOn(crypto, 'subtle', 'get').mockReturnValue(undefined);
  expect(() => scram(login)).toThrow(missing);
  subtle.mockRestore();
  // React Native does not have `crypto` at all.
  vi.stubGlobal('crypto', undefined);
  try {
    expect(() => scram(login)).toThrow(missing);
  } finally {
    vi.unstubAllGlobals();
  }
});
