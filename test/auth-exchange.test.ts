import { setImmediate as turn } from 'node:timers/promises';
import { expect, test, vi } from 'vitest';
import {
  enhancedAuthentication,
  type AuthenticationExchange,
  type AuthenticationStart,
  type AuthenticationInput,
} from '../src/auth.js';
import { encodePacket, PacketDecoder, type WirePacket } from '../src/codec.js';
import {
  createReconnectingClient,
  createSessionState,
  createTransportClient,
  type ByteInbound,
  type ByteTransport,
  type ReconnectEvent,
} from '../src/portableClient.js';
import type { ReadonlyBytes, ReadonlyDeep } from '../src/util/bytes.js';

const method = 'example';
const success = { cmd: 'connack', sessionPresent: false, reasonCode: 0, authenticationMethod: method } as const;
const challenge = { cmd: 'auth', reasonCode: 0x18, authenticationMethod: method } as const;
const verified = { cmd: 'auth', reasonCode: 0, authenticationMethod: method } as const;
const publish = { cmd: 'publish', topic: 't', payload: Uint8Array.of(7) } as const;
const provider = enhancedAuthentication({ method, start: () => ({ challenge: () => ({}), verify: () => {} }) });

function peer() {
  let input: Readonly<ByteInbound> | undefined;
  const sent: WirePacket[] = [];
  const close = vi.fn<() => Promise<void>>(async () => {
    await Promise.resolve();
  });
  const write = vi.fn<(packet: ReadonlyDeep<WirePacket>) => Promise<void> | void>();
  const transport: ByteTransport = {
    name: 'auth-test',
    async open(inbound: Readonly<ByteInbound>) {
      input = inbound;
      const decoder = new PacketDecoder();
      return Promise.resolve({
        bufferedBytes: 0,
        close,
        async write(bytes: ReadonlyBytes) {
          for (const packet of decoder.push(bytes)) {
            sent.push(packet);
            await write(packet);
          }
        },
      });
    },
  };
  return {
    transport,
    sent,
    write,
    close,
    send(...packets: readonly ReadonlyDeep<WirePacket>[]) {
      if (!input) throw new Error('No connection');
      const frame = Buffer.concat(packets.map((packet: ReadonlyDeep<WirePacket>) => encodePacket(packet)));
      input.bytes(frame);
      frame.fill(0);
    },
    end() {
      input?.end();
    },
  };
}

async function challengeTwice() {
  const broker = peer();
  const proof = Promise.withResolvers<void>();
  const inputs: number[] = [];
  const onMessage = vi.fn<() => void>();
  const authentication = enhancedAuthentication({
    method,
    start: () => ({
      initial: { authenticationData: Uint8Array.of(1), userProperties: [['k', 'first']] },
      challenge(packet: ReadonlyDeep<AuthenticationInput>) {
        inputs.push(packet.authenticationData?.[0] ?? 0);
        return {
          authenticationData: Uint8Array.of(inputs.length + 1),
          userProperties: [
            ['k', 'a'],
            ['k', 'b'],
          ],
        };
      },
      async verify(packet: ReadonlyDeep<AuthenticationInput>) {
        inputs.push(packet.authenticationData?.[0] ?? 0);
        await proof.promise;
      },
    }),
  });
  const opening = createTransportClient(broker.transport, { clientId: 'client', authentication, onMessage }).connect();
  await turn();
  expect(broker.sent[0]).toMatchObject({
    cmd: 'connect',
    authenticationMethod: method,
    authenticationData: Uint8Array.of(1),
    userProperties: [['k', 'first']],
  });
  for (const n of [2, 3]) {
    broker.send({ ...challenge, authenticationData: Uint8Array.of(10 * n) });
    await turn();
    expect(broker.sent.at(-1)).toEqual({
      ...challenge,
      authenticationData: Uint8Array.of(n),
      userProperties: [
        ['k', 'a'],
        ['k', 'b'],
      ],
    });
  }
  broker.send({ ...success, authenticationData: Uint8Array.of(40) }, publish, { ...publish, qos: 1, messageId: 8 });
  await turn();
  expect(inputs).toEqual([20, 30, 40]);
  expect(onMessage).not.toHaveBeenCalled();
  expect(broker.sent).toHaveLength(3);
  return { proof, opening, onMessage, broker };
}

test('two challenges and coalesced publications wait for the final proof', async () => {
  const { proof, opening, onMessage, broker } = await challengeTwice();
  proof.resolve();
  const session = await opening;
  expect(session.connection.authenticationMethod).toBe(method);
  await turn();
  expect(onMessage).toHaveBeenCalledTimes(2);
  expect(broker.sent.at(-1)).toMatchObject({ cmd: 'puback', messageId: 8 });
  await session.disconnect();
});

test('a bad final proof after two challenges blocks the entire suffix', async () => {
  const { proof, opening, onMessage, broker } = await challengeTwice();
  proof.reject(new Error('private proof'));
  await expect(opening).rejects.toMatchObject({ code: 'ERR_MQTT_AUTHENTICATION', message: 'MQTT authentication failed' });
  expect(onMessage).not.toHaveBeenCalled();
  expect(broker.sent.slice(3)).toEqual([{ cmd: 'disconnect', reasonCode: 0x83 }]);
  expect(broker.close).toHaveBeenCalledOnce();
});

test('an unverified CONNACK cannot drop or resend an interrupted publication', async () => {
  const sessionState = createSessionState();
  const options = { clientId: 'c', cleanStart: false, sessionExpiryInterval: 60, sessionState };
  const first = peer();
  const opening = createTransportClient(first.transport, { ...options, authentication: provider }).connect();
  await turn();
  first.send(success);
  const session = await opening;
  const interrupted = session.publish('outbox', 'hello', { qos: 1 });
  await turn();
  first.end();
  await expect(interrupted).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  const pending = sessionState.inFlight;
  expect(pending).toMatchObject([{ topic: 'outbox', messageId: 1 }]);

  const untrusted = peer();
  const proof = Promise.withResolvers<void>();
  const authentication = enhancedAuthentication({
    method,
    start: () => ({ challenge: () => ({}), verify: async () => proof.promise }),
  });
  const replacing = createTransportClient(untrusted.transport, { ...options, authentication }).connect();
  await turn();
  untrusted.send(success);
  await turn();
  expect(sessionState.inFlight).toEqual(pending);
  proof.reject(new Error('bad proof'));
  await expect(replacing).rejects.toMatchObject({ code: 'ERR_MQTT_AUTHENTICATION' });
  expect(sessionState.inFlight).toEqual(pending);
  expect(untrusted.sent.map((packet) => packet.cmd)).toEqual(['connect', 'disconnect']);

  const trusted = peer();
  const verifiedProof = Promise.withResolvers<void>();
  const trustedProvider = enhancedAuthentication({
    method,
    start: () => ({ challenge: () => ({}), verify: async () => verifiedProof.promise }),
  });
  const resuming = createTransportClient(trusted.transport, { ...options, authentication: trustedProvider }).connect();
  await turn();
  trusted.send({ ...success, sessionPresent: true });
  await turn();
  expect(trusted.sent).toHaveLength(1);
  verifiedProof.resolve();
  const resumed = await resuming;
  await turn();
  expect(trusted.sent[1]).toMatchObject({ cmd: 'publish', topic: 'outbox', messageId: 1, dup: true });
  trusted.send({ cmd: 'puback', messageId: 1, reasonCode: 0 });
  expect(sessionState.inFlight).toEqual([]);
  await resumed.disconnect();
});

test('OAUTH2-JWT obtains a fresh token for CONNECT and each renewal, including an immediate peer', async () => {
  const broker = peer();
  const phases: string[] = [];
  const verify = vi.fn<() => void>();
  const authentication = enhancedAuthentication({
    method: 'OAUTH2-JWT',
    async start(context: ReadonlyDeep<AuthenticationStart>) {
      phases.push(context.phase + ' ' + context.clientId);
      const token = await Promise.resolve(Uint8Array.of(phases.length));
      return {
        initial: { authenticationData: token },
        challenge: () => {
          throw new Error('Unexpected challenge');
        },
        verify,
      };
    },
  });
  broker.write.mockImplementation((packet: ReadonlyDeep<WirePacket>) => {
    if (packet.cmd === 'connect')
      broker.send({ ...success, assignedClientIdentifier: 'assigned', authenticationMethod: 'OAUTH2-JWT' });
    if (packet.cmd === 'auth') broker.send({ ...verified, authenticationMethod: 'OAUTH2-JWT' });
  });
  const session = await createTransportClient(broker.transport, { clientId: '', authentication }).connect();
  await session.reauthenticate();
  const wrong = { timeoutMs: 1000, timeout: 1000 };
  await expect(session.reauthenticate(wrong)).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'Unknown MQTT reauthenticate option "timeout"',
  });
  // The test passes values the types exclude, as a JavaScript caller could.
  const renew = async (options: unknown): Promise<void> => {
    await Reflect.apply(session.reauthenticate.bind(session), undefined, [options]);
  };
  await expect(renew(false)).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'MQTT reauthenticate options must be an object',
  });
  await renew(null);
  expect(phases).toEqual(['connect ', 'reauthenticate assigned', 'reauthenticate assigned']);
  expect(verify).toHaveBeenCalledTimes(3);
  expect(broker.sent).toMatchObject([
    { cmd: 'connect', authenticationMethod: 'OAUTH2-JWT', authenticationData: Uint8Array.of(1) },
    { cmd: 'auth', reasonCode: 0x19, authenticationMethod: 'OAUTH2-JWT', authenticationData: Uint8Array.of(2) },
    { cmd: 'auth', reasonCode: 0x19, authenticationMethod: 'OAUTH2-JWT', authenticationData: Uint8Array.of(3) },
  ]);
  await session.disconnect();
});

test('renewal permits a ping, a publish and an inbound delivery while it is waiting', async () => {
  const broker = peer();
  const onMessage = vi.fn<() => void>();
  const opening = createTransportClient(broker.transport, { clientId: 'c', authentication: provider, onMessage }).connect();
  await turn();
  broker.send(success);
  const session = await opening;
  const renewing = session.reauthenticate();
  await expect(session.reauthenticate()).rejects.toMatchObject({ code: 'ERR_MQTT_SESSION_IN_USE', fatal: false });
  await turn();
  broker.send(challenge);
  await turn();
  expect(broker.sent.at(-1)).toMatchObject(challenge);
  const ping = session.ping();
  await session.publish('topic', 'data');
  broker.send(publish, { cmd: 'pingresp' });
  await ping;
  expect(onMessage).toHaveBeenCalledOnce();
  broker.send(verified);
  await renewing;
  await session.disconnect();
});

const invalid: [string, WirePacket[]][] = [
  ['server renewal', [{ ...challenge, reasonCode: 0x19 }]],
  ['success before CONNACK', [verified]],
  ['method change', [{ ...challenge, authenticationMethod: 'EXAMPLE' }]],
  ['successful CONNACK without method', [{ cmd: 'connack', reasonCode: 0, sessionPresent: false }]],
  ['successful CONNACK with another method', [{ ...success, authenticationMethod: 'other' }]],
  ['second unanswered challenge', [challenge, challenge]],
  ['unanswered challenge followed by success', [challenge, success]],
  ['publication before success', [publish]],
];
test.each(invalid)('rejects %s and stops at the offending packet', async (_name, packets: readonly ReadonlyDeep<WirePacket>[]) => {
  const broker = peer();
  const opening = createTransportClient(broker.transport, { clientId: 'c', authentication: provider }).connect();
  await turn();
  broker.send(...packets);
  await expect(opening).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x82 });
  expect(broker.sent.slice(1)).toEqual([{ cmd: 'disconnect', reasonCode: 0x82 }]);
});

test('a refusal wins while a challenge is unanswered and never calls verify', async () => {
  const broker = peer();
  const answer = Promise.withResolvers<Record<string, never>>();
  const verify = vi.fn<() => void>();
  const authentication = enhancedAuthentication({ method, start: () => ({ challenge: async () => answer.promise, verify }) });
  const opening = createTransportClient(broker.transport, { clientId: 'c', authentication }).connect();
  await turn();
  broker.send(challenge, { cmd: 'connack', sessionPresent: false, reasonCode: 0x8c });
  await expect(opening).rejects.toMatchObject({ code: 'ERR_MQTT_REFUSED', reasonCode: 0x8c });
  answer.resolve({});
  await turn();
  expect(verify).not.toHaveBeenCalled();
  expect(broker.sent).toHaveLength(1);
});

test.each(['connect', 'auth'])('a late %s write failure beats a verified reply and no held traffic escapes', async (cmd) => {
  const broker = peer();
  const write = Promise.withResolvers<void>();
  broker.write.mockImplementation(async (packet: ReadonlyDeep<WirePacket>) => {
    if (packet.cmd === cmd) await write.promise;
  });
  const onMessage = vi.fn<() => void>();
  const opening = createTransportClient(broker.transport, { clientId: 'c', authentication: provider, onMessage }).connect();
  await turn();
  if (cmd === 'auth') {
    broker.send(challenge);
    await turn();
  }
  broker.send(success, publish);
  write.reject(new Error('late write'));
  await expect(opening).rejects.toThrow('late write');
  expect(onMessage).not.toHaveBeenCalled();
});

test('an aborted provider start cannot write a late CONNECT', async () => {
  const broker = peer();
  const controller = new AbortController();
  const start = Promise.withResolvers<AuthenticationExchange>();
  const authentication = enhancedAuthentication({ method, start: async () => start.promise });
  const opening = createTransportClient(broker.transport, { clientId: 'c', authentication, signal: controller.signal }).connect();
  await turn();
  controller.abort();
  await expect(opening).rejects.toMatchObject({ name: 'AbortError' });
  start.resolve({ challenge: () => ({}), verify: () => {} });
  await turn();
  expect(broker.sent).toEqual([]);
});

test('a burst of small QoS 0 publications waits for verification in arrival order regardless of Receive Maximum', async () => {
  const broker = peer();
  const proof = Promise.withResolvers<void>();
  const received: number[] = [];
  const authentication = enhancedAuthentication({
    method,
    start: () => ({ challenge: () => ({}), verify: async () => proof.promise }),
  });
  const opening = createTransportClient(broker.transport, {
    clientId: 'c',
    authentication,
    receiveMaximum: 1,
    onMessage(message) {
      received.push(message.payload[0] ?? -1);
      if (received.length === 1) broker.send({ ...publish, payload: Uint8Array.of(40) });
    },
  }).connect();
  await turn();
  broker.send(success, ...Array.from({ length: 40 }, (_, i) => ({ ...publish, payload: new Uint8Array(10).fill(i) })));
  expect(received).toEqual([]);
  proof.resolve();
  const session = await opening;
  expect(received).toEqual(Array.from({ length: 41 }, (_, i) => i));
  await session.disconnect();
});

test.each(['token', 'overflow'])('reconnect retries a transient opening failure from %s', async (failure) => {
  const broker = peer();
  const events: ReconnectEvent[] = [];
  const onMessage = vi.fn<() => void>();
  let starts = 0;
  const authentication = enhancedAuthentication({
    method,
    async start() {
      starts++;
      if (starts === 1 && failure === 'token') throw new Error('HTTP 503 with private data');
      return Promise.resolve({ challenge: () => ({}), verify: async () => Promise.resolve() });
    },
  });
  broker.write.mockImplementation((packet) => {
    if (packet.cmd !== 'connect') return;
    if (starts === 1) {
      // Four frames fit the wire budget alone, but their replay closures and packet objects also cost space.
      const large = { ...publish, payload: new Uint8Array(1024 * 1024 - 128) };
      broker.send(success, large, large, large, large);
    } else broker.send(success);
  });
  const client = createReconnectingClient(
    (options) => createTransportClient(broker.transport, options),
    { clientId: 'c', authentication, onMessage },
    {
      initialDelayMs: 1,
      maxAttempts: 2,
      onReconnect(event) {
        events.push(event);
      },
    },
  );
  await client.session();
  expect(starts).toBe(2);
  expect(events).toMatchObject([
    { kind: 'retrying', attempt: 2, error: { code: failure === 'token' ? 'ERR_MQTT_AUTHENTICATION' : 'ERR_MQTT_CAPACITY' } },
    { kind: 'connected' },
  ]);
  expect(events[0]).not.toHaveProperty('error.cause');
  expect(onMessage).not.toHaveBeenCalled();
  expect(broker.sent.filter((packet) => packet.cmd === 'connect')).toHaveLength(failure === 'token' ? 1 : 2);
  await client.disconnect();
});

test.each(['token', 'invalid', 'challenge', 'verify'])('reconnect respects the retry boundary for %s', async (failure) => {
  const broker = peer();
  const events: ReconnectEvent[] = [];
  let starts = 0;
  const authentication = enhancedAuthentication({
    method,
    start() {
      starts++;
      if (failure === 'token') throw new Error('private');
      return {
        initial: failure === 'invalid' ? { reasonString: 'invalid' } : {},
        challenge() {
          throw new Error('private');
        },
        verify() {
          throw new Error('private');
        },
      };
    },
  });
  broker.write.mockImplementation((packet) => {
    if (packet.cmd === 'connect') broker.send(failure === 'challenge' ? challenge : success);
  });
  const client = createReconnectingClient(
    (options) => createTransportClient(broker.transport, options),
    { clientId: 'c', authentication },
    {
      initialDelayMs: 1,
      maxAttempts: 2,
      onReconnect(event) {
        events.push(event);
      },
    },
  );
  await expect(client.session()).rejects.toMatchObject({ code: 'ERR_MQTT_AUTHENTICATION', fatal: true });
  expect(starts).toBe(failure === 'token' ? 2 : 1);
  expect(events.at(-1)).toMatchObject({ kind: 'stopped', reason: failure === 'token' ? 'exhausted' : 'fatal' });
});

test.each(['token', 'invalid'])('renewal preparation failure from %s leaves the connection usable', async (failure) => {
  const broker = peer();
  let starts = 0;
  const authentication = enhancedAuthentication({
    method,
    async start() {
      starts++;
      if (starts === 2 && failure === 'token') throw new Error('private');
      return Promise.resolve({
        initial: starts === 2 ? { authenticationData: new Uint8Array(65_536) } : {},
        challenge: () => ({}),
        verify: () => {},
      });
    },
  });
  broker.write.mockImplementation((packet) => {
    if (packet.cmd === 'connect') broker.send(success);
    if (packet.cmd === 'auth') broker.send(verified);
  });
  const session = await createTransportClient(broker.transport, { clientId: 'c', authentication }).connect();
  await expect(session.reauthenticate()).rejects.toMatchObject({ code: 'ERR_MQTT_AUTHENTICATION', fatal: false });
  expect(broker.sent).toHaveLength(1);
  expect(broker.close).not.toHaveBeenCalled();
  await session.reauthenticate();
  expect(broker.sent[1]).toMatchObject({ cmd: 'auth', reasonCode: 0x19 });
  await session.disconnect();
});

test('oversized initial AUTH fails before renewal starts and leaves the connection usable', async () => {
  const broker = peer();
  const opening = createTransportClient(broker.transport, { clientId: 'c', authentication: provider }).connect();
  await turn();
  broker.send({ ...success, maximumPacketSize: 6 });
  const session = await opening;
  await expect(session.reauthenticate()).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY', fatal: false });
  expect(broker.sent).toHaveLength(1);
  expect(broker.close).not.toHaveBeenCalled();
  await session.disconnect();
});

test('an oversized continuation after the renewal started ends the session', async () => {
  const broker = peer();
  const authentication = enhancedAuthentication({
    method,
    start: () => ({ challenge: () => ({ reasonString: 'a reply over the broker limit' }), verify: () => {} }),
  });
  const opening = createTransportClient(broker.transport, { clientId: 'c', authentication }).connect();
  await turn();
  broker.send({ ...success, maximumPacketSize: 16 });
  const session = await opening;
  const renewal = session.reauthenticate();
  await turn();
  broker.send(challenge);
  await expect(renewal).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY', fatal: true });
  await turn();
  expect(broker.sent.slice(1)).toEqual([
    { ...challenge, reasonCode: 0x19 },
    { cmd: 'disconnect', reasonCode: 0x83 },
  ]);
  expect(broker.close).toHaveBeenCalledOnce();
});

test('the client refuses an unnegotiated renewal without closing the connection', async () => {
  const broker = peer();
  const opening = createTransportClient(broker.transport, { clientId: 'c' }).connect();
  await turn();
  broker.send({ cmd: 'connack', reasonCode: 0, sessionPresent: false });
  const session = await opening;
  await expect(session.reauthenticate()).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  await session.disconnect();
});

test('renewal cancellation before writing keeps the connection usable and ignores late credentials', async () => {
  const broker = peer();
  const first = Promise.withResolvers<AuthenticationExchange>();
  let starts = 0;
  let cancelled: Readonly<AbortSignal> | undefined;
  const exchange = { challenge: () => ({}), verify: () => {} };
  const authentication = enhancedAuthentication({
    method,
    async start(context: AuthenticationStart) {
      starts++;
      if (starts === 2) {
        cancelled = context.signal;
        return first.promise;
      }
      return Promise.resolve(exchange);
    },
  });
  const opening = createTransportClient(broker.transport, { clientId: 'c', authentication }).connect();
  await turn();
  broker.send(success);
  const session = await opening;
  const controller = new AbortController();
  const renewal = session.reauthenticate({ signal: controller.signal });
  controller.abort();
  await expect(renewal).rejects.toMatchObject({ code: 'ERR_MQTT_ABORTED', fatal: false });
  expect(cancelled?.aborted).toBe(true);
  const next = session.reauthenticate();
  first.resolve(exchange);
  await turn();
  expect(broker.sent.slice(1)).toEqual([{ ...challenge, reasonCode: 0x19 }]);
  broker.send(verified);
  await next;
  await session.disconnect();
});

test.each(['abort', 'timeout', 'bad proof', 'close'])('renewal failure after AUTH retires the session on %s', async (failure) => {
  const broker = peer();
  const authentication = enhancedAuthentication({
    method,
    start(context: AuthenticationStart) {
      return {
        challenge: () => ({}),
        verify() {
          if (context.phase === 'reauthenticate') throw new Error('unsupported proof');
        },
      };
    },
  });
  const opening = createTransportClient(broker.transport, { clientId: 'c', authentication }).connect();
  await turn();
  broker.send(success);
  const session = await opening;
  const controller = new AbortController();
  const error = session
    .reauthenticate({ signal: controller.signal, timeoutMs: failure === 'timeout' ? 25 : 1500 })
    .catch((reason: unknown) => reason);
  await turn();
  if (failure === 'abort') controller.abort();
  if (failure === 'bad proof') broker.send(verified);
  if (failure === 'close') broker.end();
  const reason = await error;
  expect(reason).toMatchObject({
    fatal: true,
    code:
      failure === 'abort'
        ? 'ERR_MQTT_ABORTED'
        : failure === 'timeout'
          ? 'ERR_MQTT_TIMEOUT'
          : failure === 'close'
            ? 'ERR_MQTT_TRANSPORT'
            : 'ERR_MQTT_AUTHENTICATION',
  });
  await expect(session.publish('topic', 'data')).rejects.toBe(reason);
  expect(broker.sent[1]).toMatchObject({ cmd: 'auth', reasonCode: 0x19 });
  await turn();
  expect(broker.close).toHaveBeenCalledOnce();
});

test('the opening deadline covers a stalled verifier', async () => {
  const broker = peer();
  const proof = Promise.withResolvers<void>();
  const onMessage = vi.fn<() => void>();
  const authentication = enhancedAuthentication({
    method,
    start: () => ({ challenge: () => ({}), verify: async () => proof.promise }),
  });
  broker.write.mockImplementation((packet: ReadonlyDeep<WirePacket>) => {
    if (packet.cmd === 'connect') broker.send(success, publish);
  });
  const opening = createTransportClient(broker.transport, {
    clientId: 'c',
    authentication,
    onMessage,
    connectTimeoutMs: 50,
  }).connect();
  await expect(opening).rejects.toMatchObject({ code: 'ERR_MQTT_TIMEOUT' });
  proof.resolve();
  await turn();
  expect(onMessage).not.toHaveBeenCalled();
});

test('a provider cannot signal failed verification by returning false and accidentally open the session', async () => {
  const broker = peer();
  // @ts-expect-error A JavaScript verifier can return false instead of throwing.
  const authentication = enhancedAuthentication({ method, start: () => ({ challenge: () => ({}), verify: () => false }) });
  const opening = createTransportClient(broker.transport, { clientId: 'c', authentication }).connect();
  await turn();
  broker.send(success, publish);
  await expect(opening).rejects.toMatchObject({ code: 'ERR_MQTT_AUTHENTICATION' });
});

test('a forged configuration never opens the transport', async () => {
  const broker = peer();
  // @ts-expect-error Only the helper can create an Authentication.
  const opening = createTransportClient(broker.transport, { clientId: 'c', authentication: { method } }).connect();
  await expect(opening).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
  expect(broker.sent).toEqual([]);
  expect(broker.close).not.toHaveBeenCalled();
});

test.each(['reason', 'large', 'throw'])(
  'invalid initial proof fails locally without leaking provider data on %s',
  async (problem) => {
    const broker = peer();
    const secret = 'secret-proof';
    const authentication = enhancedAuthentication({
      method,
      start() {
        if (problem === 'throw') throw new Error(secret);
        return {
          initial: problem === 'reason' ? { reasonString: secret } : { authenticationData: new Uint8Array(65_536) },
          challenge: () => ({}),
          verify: () => {},
        };
      },
    });
    const failure = await createTransportClient(broker.transport, { clientId: 'c', authentication })
      .connect()
      .catch((reason: unknown) => reason);
    expect(failure).toMatchObject({ code: 'ERR_MQTT_AUTHENTICATION' });
    expect(failure).not.toHaveProperty('cause');
    expect(broker.sent).toEqual([]);
    expect(broker.close).toHaveBeenCalledOnce();
  },
);

test('renewal verifies a fresh proof and blocks a second challenge until the first reply is sent', async () => {
  const broker = peer();
  const response = Promise.withResolvers<Record<string, never>>();
  const authentication = enhancedAuthentication({
    method,
    start: () => ({ challenge: async () => response.promise, verify: () => {} }),
  });
  const opening = createTransportClient(broker.transport, { clientId: 'c', authentication }).connect();
  await turn();
  broker.send(success);
  const session = await opening;
  const renewal = session.reauthenticate();
  await turn();
  broker.send(challenge, challenge);
  await expect(renewal).rejects.toMatchObject({ code: 'ERR_MQTT_PROTOCOL', reasonCode: 0x82 });
  response.resolve({});
  await turn();
  expect(broker.sent.slice(2)).toEqual([{ cmd: 'disconnect', reasonCode: 0x82 }]);
});

test('broker closure while verifying cancels the provider and late verification cannot release traffic', async () => {
  const broker = peer();
  const proof = Promise.withResolvers<void>();
  let signal: Readonly<AbortSignal> | undefined;
  const onMessage = vi.fn<() => void>();
  const authentication = enhancedAuthentication({
    method,
    start(context: AuthenticationStart) {
      signal = context.signal;
      return { challenge: () => ({}), verify: async () => proof.promise };
    },
  });
  const opening = createTransportClient(broker.transport, { clientId: 'c', authentication, onMessage }).connect();
  await turn();
  broker.send(success, publish);
  broker.end();
  await expect(opening).rejects.toMatchObject({ code: 'ERR_MQTT_TRANSPORT' });
  expect(signal?.aborted).toBe(true);
  proof.resolve();
  await turn();
  expect(onMessage).not.toHaveBeenCalled();
});
