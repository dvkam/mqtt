import { afterEach, expect, test, vi } from 'vitest';
import { createTcpClient, createTransportClient, type ByteInbound, type ByteTransport, type SessionEnd } from '../src/index.js';
import { PacketDecoder } from '../src/codec.js';
import { connectPortable, type PacketTransport } from '../src/portable.js';
import { createWebSocketClient } from '../src/websocketClient.js';
import type { ReadonlyBytes } from '../src/util/bytes.js';

const connack = Uint8Array.of(0x20, 6, 0, 0, 3, 0x13, 0, 1);
const connackWithoutKeepAlive = Uint8Array.of(0x20, 3, 0, 0, 0);
const connackWithZeroKeepAlive = Uint8Array.of(0x20, 6, 0, 0, 3, 0x13, 0, 0);
const pingresp = Uint8Array.of(0xd0, 0);

function connackWithServerKeepAlive(seconds: number): Uint8Array {
  return Uint8Array.of(0x20, 6, 0, 0, 3, 0x13, (seconds >> 8) & 0xff, seconds & 0xff);
}

afterEach(() => {
  vi.useRealTimers();
});

function scriptedPeer(
  reply: ReadonlyBytes = connack,
  connackDelayMs = 0,
  timeoutMs = 250,
  keepAlive?: number,
  onWrite: () => void = () => {},
) {
  let inbound: ByteInbound | undefined;
  let connectKeepAlive: number | undefined;
  const commands: number[] = [];
  const closed: boolean[] = [];
  const ends: SessionEnd[] = [];
  const caller = new AbortController();
  let finishWrite: (() => void) | undefined;
  let finishDisconnectWrite: (() => void) | undefined;
  let holdConnect = false;
  let holdPing = false;
  let holdDisconnect = false;
  const transport: ByteTransport = {
    name: 'Keep Alive peer',
    async open(input: Readonly<ByteInbound>) {
      inbound = input;
      return Promise.resolve({
        bufferedBytes: 0,
        async write(bytes: ReadonlyBytes) {
          const command = (bytes[0] ?? 0) >> 4;
          commands.push(command);
          onWrite();
          if (command === 1) {
            const [packet] = new PacketDecoder().push(bytes);
            if (packet?.cmd === 'connect') connectKeepAlive = packet.keepAlive;
            if (connackDelayMs === 0) input.bytes(reply);
            else
              setTimeout(() => {
                input.bytes(reply);
              }, connackDelayMs);
          }
          if ((command === 1 && holdConnect) || (command === 12 && holdPing))
            await new Promise<void>((resolve) => {
              finishWrite = resolve;
            });
          if (command === 14 && holdDisconnect)
            await new Promise<void>((resolve) => {
              finishDisconnectWrite = resolve;
            });
        },
        async close(force) {
          closed.push(force);
          finishWrite?.();
          finishDisconnectWrite?.();
          return Promise.resolve();
        },
      });
    },
  };
  const factory = createTransportClient(transport, {
    clientId: 'server-keep-alive',
    keepAlive,
    signal: caller.signal,
    timeoutMs,
    connectTimeoutMs: timeoutMs,
    onSessionEnd: (outcome) => {
      ends.push(outcome);
    },
  });
  return {
    factory,
    caller,
    commands,
    closed,
    ends,
    connectKeepAlive() {
      return connectKeepAlive;
    },
    answerPing() {
      inbound?.bytes(pingresp);
    },
    acknowledgePublish() {
      inbound?.bytes(Uint8Array.of(0x40, 2, 0, 1));
    },
    blockConnectWrite() {
      holdConnect = true;
    },
    blockPingWrite() {
      holdPing = true;
    },
    blockDisconnectWrite() {
      holdDisconnect = true;
    },
    completeDisconnectWrite() {
      finishDisconnectWrite?.();
    },
  };
}

test('the broker override schedules an idle PINGREQ and successful writes defer it', async () => {
  vi.useFakeTimers();
  const peer = scriptedPeer();
  const client = await peer.factory.connect();

  await vi.advanceTimersByTimeAsync(600);
  await client.publish('ci/idle', 'hello');
  // The idle time counts from the check at 500 ms, the last one before the write.
  await vi.advanceTimersByTimeAsync(649);
  expect(peer.commands).toEqual([1, 3]);
  await vi.advanceTimersByTimeAsync(1);
  expect(peer.commands).toEqual([1, 3, 12]);

  peer.answerPing();
  await vi.advanceTimersByTimeAsync(750);
  expect(peer.commands).toEqual([1, 3, 12, 12]);
  peer.answerPing();
  await client.disconnect();
  expect(vi.getTimerCount()).toBe(0);
});

test.each([Uint8Array.of(0x20, 3, 0, 0, 0), Uint8Array.of(0x20, 6, 0, 0, 3, 0x13, 0, 0)])(
  'CONNECT Keep Alive 0 sends no automatic pings if the server value is absent or zero (%j)',
  async (reply: ReadonlyBytes) => {
    vi.useFakeTimers();
    const peer = scriptedPeer(reply, 0, 250, 0);
    const client = await peer.factory.connect();
    await vi.advanceTimersByTimeAsync(5000);
    expect(peer.commands).toEqual([1]);
    expect(vi.getTimerCount()).toBe(0);
    await client.disconnect();
  },
);

test('a delayed CONNACK keeps the deadline anchored to the CONNECT write', async () => {
  vi.useFakeTimers();
  const peer = scriptedPeer(connack, 200);
  const connecting = peer.factory.connect();
  await vi.advanceTimersByTimeAsync(200);
  const client = await connecting;
  await vi.advanceTimersByTimeAsync(549);
  expect(peer.commands).toEqual([1]);
  await vi.advanceTimersByTimeAsync(1);
  expect(peer.commands).toEqual([1, 12]);
  peer.answerPing();
  await client.disconnect();
});

test.each([
  { keepAlive: 1, timeoutMs: 3000, endsAt: 1000 },
  { keepAlive: 2, timeoutMs: 3000, endsAt: 2000 },
  { keepAlive: 1, timeoutMs: 250, endsAt: 250 },
  { keepAlive: 0, timeoutMs: 3000, endsAt: 3000 },
])(
  'no CONNACK with Keep Alive $keepAlive and connectTimeoutMs $timeoutMs ends the attempt after $endsAt ms',
  async (limits: Readonly<{ keepAlive: number; timeoutMs: number; endsAt: number }>) => {
    vi.useFakeTimers();
    const peer = scriptedPeer(connack, 10_000, limits.timeoutMs, limits.keepAlive);
    let failure: unknown;
    void peer.factory.connect().catch((reason: unknown) => {
      failure = reason;
    });
    await vi.advanceTimersByTimeAsync(limits.endsAt - 1);
    expect(failure).toBeUndefined();
    await vi.advanceTimersByTimeAsync(1);
    expect(failure).toMatchObject({ code: 'ERR_MQTT_TIMEOUT', fatal: true });
    expect(peer.commands).toEqual([1]);
    expect(peer.closed).toEqual([true]);
  },
);

test.each([
  { reply: connackWithoutKeepAlive, keepAlive: 1, endsAt: 1000 },
  { reply: connackWithServerKeepAlive(1), keepAlive: 60, endsAt: 1000 },
  { reply: connackWithServerKeepAlive(1), keepAlive: 0, endsAt: 1000 },
  { reply: connackWithServerKeepAlive(2), keepAlive: 1, endsAt: 2000 },
  { reply: connackWithZeroKeepAlive, keepAlive: 1, endsAt: 3000 },
])(
  'a CONNECT write that hangs after CONNACK $reply ends the attempt with Keep Alive $keepAlive after $endsAt ms',
  async (stalled: Readonly<{ reply: ReadonlyBytes; keepAlive: number; endsAt: number }>) => {
    vi.useFakeTimers();
    const peer = scriptedPeer(stalled.reply, 0, 3000, stalled.keepAlive);
    peer.blockConnectWrite();
    const ended = peer.factory.connect().then(
      () => undefined,
      (reason: unknown) => reason,
    );
    await vi.advanceTimersByTimeAsync(stalled.endsAt - 1);
    expect(peer.closed).toEqual([]);
    await vi.advanceTimersByTimeAsync(1);
    expect(await ended).toMatchObject({ code: 'ERR_MQTT_TIMEOUT' });
    expect(peer.closed).toEqual([true]);
    expect(vi.getTimerCount()).toBe(0);
  },
);

test.each([
  { name: 'just inside the Keep Alive', reply: connackWithoutKeepAlive, delayMs: 999, keepAlive: 1 },
  { name: 'with a Server Keep Alive that has passed', reply: connackWithServerKeepAlive(1), delayMs: 1500, keepAlive: 2 },
])(
  'a CONNACK $name connects and PINGREQ follows at once',
  async (late: Readonly<{ reply: ReadonlyBytes; delayMs: number; keepAlive: number }>) => {
    vi.useFakeTimers();
    const peer = scriptedPeer(late.reply, late.delayMs, 3000, late.keepAlive);
    const connecting = peer.factory.connect();
    await vi.advanceTimersByTimeAsync(late.delayMs);
    const client = await connecting;
    await vi.advanceTimersByTimeAsync(1);
    expect(peer.commands).toEqual([1, 12]);
    peer.answerPing();
    // The limit on the CONNECT ends with it.
    await vi.advanceTimersByTimeAsync(700);
    expect(peer.ends).toEqual([]);
    await client.disconnect();
    expect(vi.getTimerCount()).toBe(0);
  },
);

test('a manual ping owns its response while the idle timer expires', async () => {
  vi.useFakeTimers();
  const peer = scriptedPeer();
  const client = await peer.factory.connect();
  await vi.advanceTimersByTimeAsync(650);
  const manual = client.ping();
  await vi.advanceTimersByTimeAsync(150);
  expect(peer.commands).toEqual([1, 12]);
  await expect(client.ping()).rejects.toThrow('Another acknowledgment is pending');
  peer.answerPing();
  await manual;
  await vi.advanceTimersByTimeAsync(600);
  expect(peer.commands).toEqual([1, 12, 12]);
  peer.answerPing();
  await client.disconnect();
});

test('a manual ping can wait on an automatic exchange without another write', async () => {
  vi.useFakeTimers();
  const peer = scriptedPeer();
  const client = await peer.factory.connect();
  await vi.advanceTimersByTimeAsync(750);
  const answered = vi.fn<() => void>();
  const manual = client.ping().then(answered);
  await vi.advanceTimersByTimeAsync(50);
  expect(peer.commands).toEqual([1, 12]);
  expect(answered).not.toHaveBeenCalled();
  peer.answerPing();
  await manual;
  expect(answered).toHaveBeenCalledOnce();
  await client.disconnect();
});

test.each(['no response', 'blocked write'] as const)('an automatic ping retires the session on %s', async (mode) => {
  vi.useFakeTimers();
  const peer = scriptedPeer();
  const client = await peer.factory.connect();
  if (mode === 'blocked write') peer.blockPingWrite();
  await vi.advanceTimersByTimeAsync(750);
  expect(peer.commands).toEqual([1, 12]);
  const outcome = client.ping().catch((reason: unknown) => reason);
  if (mode === 'blocked write') peer.answerPing();
  await vi.advanceTimersByTimeAsync(250);
  const error = await outcome;
  expect(error).toMatchObject({ message: 'MQTT operation timed out', code: 'ERR_MQTT_TIMEOUT', fatal: true });
  expect(peer.ends).toEqual([{ kind: 'error', error }]);
  await expect(client.ping()).rejects.toBe(error);
  expect(peer.closed).toContain(true);
  expect(vi.getTimerCount()).toBe(0);
  await vi.advanceTimersByTimeAsync(5000);
  expect(peer.commands).toEqual([1, 12]);
});

test('abort stops the idle timer and keeps the original error', async () => {
  vi.useFakeTimers();
  const peer = scriptedPeer();
  const client = await peer.factory.connect();
  await vi.advanceTimersByTimeAsync(749);
  const reason = new Error('caller stopped');
  peer.caller.abort(reason);
  await expect(client.ping()).rejects.toBe(reason);
  await vi.advanceTimersByTimeAsync(2000);
  expect(peer.commands).toEqual([1]);
  expect(peer.ends).toEqual([{ kind: 'error', error: reason }]);
  expect(vi.getTimerCount()).toBe(0);
});

test('an automatic ping timeout cannot preempt a graceful disconnect already writing', async () => {
  vi.useFakeTimers();
  const peer = scriptedPeer();
  const client = await peer.factory.connect();
  await vi.advanceTimersByTimeAsync(950);
  peer.blockDisconnectWrite();
  const closing = client.disconnect().catch((error: unknown) => error);
  await vi.advanceTimersByTimeAsync(100);
  expect(peer.commands).toEqual([1, 12, 14]);
  peer.completeDisconnectWrite();
  await expect(closing).resolves.toBeUndefined();
  expect(peer.closed).toEqual([false]);
  expect(peer.ends).toEqual([{ kind: 'disconnect' }]);
  expect(vi.getTimerCount()).toBe(0);
});

test('a long operation timeout cannot leave a second idle interval without any control traffic', async () => {
  vi.useFakeTimers();
  const peer = scriptedPeer(connack, 0, 3000);
  const client = await peer.factory.connect();
  await vi.advanceTimersByTimeAsync(750);
  const outcome = client.ping().catch((reason: unknown) => reason);
  await vi.advanceTimersByTimeAsync(749);
  expect(peer.ends).toEqual([]);
  await vi.advanceTimersByTimeAsync(1);
  expect(peer.ends).toHaveLength(1);
  await expect(outcome).resolves.toMatchObject({ message: 'MQTT Keep Alive deadline expired' });
  expect(peer.commands).toEqual([1, 12]);
  expect(vi.getTimerCount()).toBe(0);
});

test('a blocked manual ping cannot postpone the existing idle deadline', async () => {
  vi.useFakeTimers();
  const peer = scriptedPeer(connack, 0, 3000);
  const client = await peer.factory.connect();
  await vi.advanceTimersByTimeAsync(650);
  peer.blockPingWrite();
  const outcome = client.ping().catch((reason: unknown) => reason);
  await vi.advanceTimersByTimeAsync(100);
  expect(peer.ends).toHaveLength(1);
  await expect(outcome).resolves.toMatchObject({ message: 'MQTT Keep Alive deadline expired' });
  expect(peer.commands).toEqual([1, 12]);
  expect(vi.getTimerCount()).toBe(0);
});

test('successful writes let a manual ping keep its configured response timeout', async () => {
  vi.useFakeTimers();
  const peer = scriptedPeer(connack, 0, 3000);
  const client = await peer.factory.connect();
  const manual = client.ping().catch((reason: unknown) => reason);
  await vi.advanceTimersByTimeAsync(700);
  await client.publish('ci/idle', 'still writing');
  await vi.advanceTimersByTimeAsync(300);
  expect(peer.ends).toEqual([]);
  peer.answerPing();
  await expect(manual).resolves.toBeUndefined();
  await client.disconnect();
  expect(peer.commands).toEqual([1, 12, 3, 14]);
});

test('the live connection keeps its heartbeat while disconnect waits for PUBACK', async () => {
  vi.useFakeTimers();
  const peer = scriptedPeer(connack, 0, 3000);
  const client = await peer.factory.connect();
  const publication = client.publish('ci/draining', 'hello', { qos: 1 });
  const closing = client.disconnect();
  const settled = Promise.allSettled([publication, closing]);
  try {
    await vi.advanceTimersByTimeAsync(750);
    expect(peer.commands).toEqual([1, 3, 12]);
    peer.answerPing();
    await vi.advanceTimersByTimeAsync(500);
    peer.acknowledgePublish();
    await Promise.all([publication, closing]);
    expect(peer.commands).toEqual([1, 3, 12, 14]);
    expect(vi.getTimerCount()).toBe(0);
  } finally {
    peer.caller.abort(new Error('fixture ended'));
    await settled;
  }
});

test('Keep Alive defaults to 60 seconds and sends PINGREQ after 45 seconds without a write', async () => {
  vi.useFakeTimers();
  const peer = scriptedPeer(connackWithoutKeepAlive);
  const client = await peer.factory.connect();
  expect(peer.connectKeepAlive()).toBe(60);
  expect(client.connection).toMatchObject({ keepAlive: 60, serverKeepAlive: 0 });
  await vi.advanceTimersByTimeAsync(44_999);
  expect(peer.commands).toEqual([1]);
  await vi.advanceTimersByTimeAsync(1);
  expect(peer.commands).toEqual([1, 12]);
  peer.answerPing();
  await client.disconnect();
  expect(vi.getTimerCount()).toBe(0);
});

test('a client that only receives ends a session whose broker stopped answering', async () => {
  vi.useFakeTimers();
  const peer = scriptedPeer(connackWithoutKeepAlive, 0, 3000);
  await peer.factory.connect();
  await vi.advanceTimersByTimeAsync(45_000 + 3000);
  expect(peer.commands).toEqual([1, 12]);
  expect(peer.ends).toMatchObject([{ kind: 'error', error: { code: 'ERR_MQTT_TIMEOUT' } }]);
  expect(vi.getTimerCount()).toBe(0);
});

test('no two packets of an idle client are further apart than the Keep Alive', async () => {
  vi.useFakeTimers();
  const sentAt: number[] = [];
  const peer = scriptedPeer(connackWithoutKeepAlive, 0, 250, 1, () => {
    sentAt.push(performance.now());
  });
  const client = await peer.factory.connect();
  for (let step = 0; step < 100; step++) {
    if (step % 17 === 0) await client.publish('ci/idle', 'hello');
    await vi.advanceTimersByTimeAsync(100);
    peer.answerPing();
  }
  const gaps = sentAt.slice(1).map((time, index) => time - (sentAt[index] ?? 0));
  expect(gaps.length).toBeGreaterThan(10);
  expect(Math.max(...gaps)).toBeLessThanOrEqual(1000);
  await client.disconnect();
});

test.each([1, 100, 249, 250, 251, 499, 500, 600, 749])(
  'after a write %i ms into the interval, PINGREQ goes out between half and three quarters of the Keep Alive later',
  async (offset) => {
    vi.useFakeTimers();
    const peer = scriptedPeer();
    const client = await peer.factory.connect();
    await vi.advanceTimersByTimeAsync(offset);
    await client.publish('ci/idle', 'hello');
    await vi.advanceTimersByTimeAsync(499);
    expect(peer.commands).toEqual([1, 3]);
    await vi.advanceTimersByTimeAsync(251);
    expect(peer.commands).toEqual([1, 3, 12]);
    peer.answerPing();
    await client.disconnect();
  },
);

test('a check that runs late does not end the session for a ping that was sent a moment before', async () => {
  vi.useFakeTimers();
  const peer = scriptedPeer(undefined, undefined, 3000);
  const client = await peer.factory.connect();
  // The clock moves on without a timer, as in a tab whose timers the browser holds back.
  const now = vi.spyOn(performance, 'now');
  const start = performance.now();
  now.mockReturnValue(start + 740);
  const ping = client.ping();
  await vi.advanceTimersByTimeAsync(0);
  expect(peer.commands).toEqual([1, 12]);
  now.mockReturnValue(start + 752);
  await vi.advanceTimersByTimeAsync(250);
  now.mockRestore();
  peer.answerPing();
  await expect(ping).resolves.toBeUndefined();
  await client.disconnect();
});

test('a ping that is rejected does not move the Keep Alive deadline', async () => {
  vi.useFakeTimers();
  const peer = scriptedPeer(undefined, undefined, 3000);
  const client = await peer.factory.connect();
  const now = vi.spyOn(performance, 'now');
  const start = performance.now();
  now.mockReturnValue(start + 1);
  const ended = client.ping().catch((error: unknown) => error);
  await vi.advanceTimersByTimeAsync(0);
  now.mockReturnValue(start + 400);
  await expect(client.ping()).rejects.toMatchObject({ code: 'ERR_MQTT_CAPACITY' });
  // The first check runs at 450 ms and arms the next one for 751 ms, three quarters of a second after the PINGREQ.
  now.mockReturnValue(start + 450);
  await vi.advanceTimersByTimeAsync(250);
  now.mockReturnValue(start + 700);
  await vi.advanceTimersByTimeAsync(250);
  now.mockReturnValue(start + 751);
  await vi.advanceTimersByTimeAsync(51);
  await expect(ended).resolves.toMatchObject({ code: 'ERR_MQTT_TIMEOUT', message: 'MQTT Keep Alive deadline expired' });
  now.mockRestore();
  expect(peer.commands).toEqual([1, 12]);
});

test('client Keep Alive schedules automatic PINGREQ when the broker omits Server Keep Alive', async () => {
  vi.useFakeTimers();
  const peer = scriptedPeer(connackWithoutKeepAlive, 0, 250, 2);
  const client = await peer.factory.connect();
  expect(peer.connectKeepAlive()).toBe(2);
  expect(client.connection).toMatchObject({ keepAlive: 2, serverKeepAlive: 0 });

  await vi.advanceTimersByTimeAsync(1200);
  await client.publish('ci/idle', 'hello');
  // The idle time counts from the check at 1,000 ms, the last one before the write.
  await vi.advanceTimersByTimeAsync(1299);
  expect(peer.commands).toEqual([1, 3]);
  await vi.advanceTimersByTimeAsync(1);
  expect(peer.commands).toEqual([1, 3, 12]);

  peer.answerPing();
  await vi.advanceTimersByTimeAsync(1500);
  expect(peer.commands).toEqual([1, 3, 12, 12]);
  peer.answerPing();
  await client.disconnect();
  expect(vi.getTimerCount()).toBe(0);
});

test('explicit broker Server Keep Alive 0 disables automatic pings even when client Keep Alive is positive', async () => {
  vi.useFakeTimers();
  const peer = scriptedPeer(connackWithZeroKeepAlive, 0, 250, 2);
  const client = await peer.factory.connect();
  expect(peer.connectKeepAlive()).toBe(2);
  expect(client.connection).toMatchObject({ keepAlive: 0, serverKeepAlive: 0 });
  await vi.advanceTimersByTimeAsync(5000);
  expect(peer.commands).toEqual([1]);
  expect(vi.getTimerCount()).toBe(0);
  await client.disconnect();
});

test.each([
  ['shorter', 5, 1],
  ['longer', 1, 3],
] as const)(
  'a %s broker Server Keep Alive (%i -> %i) overrides the client Keep Alive',
  async (_kind, requested, brokerOverride) => {
    vi.useFakeTimers();
    const peer = scriptedPeer(connackWithServerKeepAlive(brokerOverride), 0, 250, requested);
    const client = await peer.factory.connect();
    expect(peer.connectKeepAlive()).toBe(requested);
    expect(client.connection).toMatchObject({ keepAlive: brokerOverride, serverKeepAlive: brokerOverride });
    await vi.advanceTimersByTimeAsync(brokerOverride * 750 - 1);
    expect(peer.commands).toEqual([1]);
    await vi.advanceTimersByTimeAsync(1);
    expect(peer.commands).toEqual([1, 12]);
    peer.answerPing();
    await client.disconnect();
    expect(vi.getTimerCount()).toBe(0);
  },
);

test('client Keep Alive 65535 encodes uint16 max and schedules PINGREQ at three quarters of it', async () => {
  vi.useFakeTimers();
  const peer = scriptedPeer(connackWithoutKeepAlive, 0, 250, 65_535);
  const client = await peer.factory.connect();
  expect(peer.connectKeepAlive()).toBe(65_535);
  expect(client.connection.keepAlive).toBe(65_535);
  await vi.advanceTimersByTimeAsync(65_535 * 750 - 1);
  expect(peer.commands).toEqual([1]);
  await vi.advanceTimersByTimeAsync(1);
  expect(peer.commands).toEqual([1, 12]);
  peer.answerPing();
  await client.disconnect();
  expect(vi.getTimerCount()).toBe(0);
});

test('negative zero Keep Alive normalizes to 0', async () => {
  vi.useFakeTimers();
  const peer = scriptedPeer(connackWithoutKeepAlive, 0, 250, -0);
  const client = await peer.factory.connect();
  expect(peer.connectKeepAlive()).toBe(0);
  expect(Object.is(client.connection.keepAlive, 0)).toBe(true);
  // The timer of the operation deadline stays idle until then.
  await vi.advanceTimersByTimeAsync(250);
  expect(vi.getTimerCount()).toBe(0);
  await client.disconnect();
});

test('client Keep Alive retains the value captured at connect across option mutation', async () => {
  vi.useFakeTimers();
  let inbound: ByteInbound | undefined;
  let connectKeepAlive: number | undefined;
  const commands: number[] = [];
  const options = { clientId: 'stable-keep-alive', keepAlive: 2 };
  const transport: ByteTransport = {
    name: 'Mutating Keep Alive peer',
    async open(input: Readonly<ByteInbound>) {
      inbound = input;
      options.keepAlive = Infinity;
      return Promise.resolve({
        bufferedBytes: 0,
        async write(bytes: ReadonlyBytes) {
          const command = (bytes[0] ?? 0) >> 4;
          commands.push(command);
          if (command === 1) {
            const [packet] = new PacketDecoder().push(bytes);
            if (packet?.cmd === 'connect') connectKeepAlive = packet.keepAlive;
            input.bytes(connackWithoutKeepAlive);
          }
          return Promise.resolve();
        },
        async close() {
          return Promise.resolve();
        },
      });
    },
  };
  const client = await createTransportClient(transport, options).connect();
  expect(connectKeepAlive).toBe(2);
  expect(client.connection.keepAlive).toBe(2);
  await vi.advanceTimersByTimeAsync(1500);
  expect(commands).toEqual([1, 12]);
  inbound?.bytes(pingresp);
  await client.disconnect();
  expect(vi.getTimerCount()).toBe(0);
});

const invalidKeepAlives = [-1, 0.5, 1.5, 65_536, Number.NaN, Infinity, -Infinity];

test.each(invalidKeepAlives)('rejects invalid custom transport Keep Alive %s before opening', async (keepAlive) => {
  const open = vi.fn<ByteTransport['open']>(() => {
    throw new Error('transport opened');
  });
  const factory = createTransportClient({ name: 'unused', open }, { clientId: 'invalid-keep-alive', keepAlive });
  await expect(factory.connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'MQTT keepAlive must be an integer from 0 to 65535',
    fatal: false,
  });
  expect(open).not.toHaveBeenCalled();
});

test.each(invalidKeepAlives)('rejects invalid TCP Keep Alive %s before endpoint access', async (keepAlive) => {
  const endpoint = vi.fn<() => never>(() => {
    throw new Error('endpoint accessed');
  });
  const factory = createTcpClient({
    clientId: 'invalid-keep-alive',
    keepAlive,
    get host(): string {
      return endpoint();
    },
  });
  await expect(factory.connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'MQTT keepAlive must be an integer from 0 to 65535',
    fatal: false,
  });
  expect(endpoint).not.toHaveBeenCalled();
});

test.each(invalidKeepAlives)('rejects invalid Node WebSocket Keep Alive %s before endpoint access', async (keepAlive) => {
  const endpoint = vi.fn<() => never>(() => {
    throw new Error('endpoint accessed');
  });
  const factory = createWebSocketClient({
    clientId: 'invalid-keep-alive',
    keepAlive,
    get url(): string {
      return endpoint();
    },
  });
  await expect(factory.connect()).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'MQTT keepAlive must be an integer from 0 to 65535',
    fatal: false,
  });
  expect(endpoint).not.toHaveBeenCalled();
});

test.each(invalidKeepAlives)('rejects invalid portable Keep Alive %s before registration', async (keepAlive) => {
  const listen = vi.fn<() => never>(() => {
    throw new Error('transport registered');
  });
  const send = vi.fn<() => Promise<void>>(async () => {});
  const close = vi.fn<() => Promise<void>>(async () => {});
  const transport: PacketTransport = { listen, send, close };
  await expect(connectPortable(transport, { clientId: 'invalid-keep-alive', keepAlive })).rejects.toMatchObject({
    code: 'ERR_MQTT_INVALID_ARGUMENT',
    message: 'MQTT keepAlive must be an integer from 0 to 65535',
    fatal: false,
  });
  expect(listen).not.toHaveBeenCalled();
  expect(send).not.toHaveBeenCalled();
  expect(close).not.toHaveBeenCalled();
});

test('pre-aborted connection keeps its abort reason ahead of invalid Keep Alive', async () => {
  const reason = new Error('already aborted');
  const factory = createTcpClient({
    clientId: 'aborted',
    host: 'unused',
    keepAlive: -1,
    signal: AbortSignal.abort(reason),
  });
  await expect(factory.connect()).rejects.toBe(reason);
});
