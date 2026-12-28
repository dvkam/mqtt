import type { ClientPacket } from '../src/codec.js';
import type { ReceivedPacket } from '../src/portable.js';
import { expect, test, vi } from 'vitest';
import { connectPortable, type PacketTransport } from '../src/portable.js';
import { ProtocolInputError } from '../src/protocolInputError.js';
import type { SessionEnd } from '../src/session.js';
import { echo, sentText, utf8 } from './experiments/portable-packets.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';

test.each(['', '+', 'a/#', 'a+b', 'a\u0000b', '\uD800', '\uDC00', 'a'.repeat(65_536), 'é'.repeat(32_768)])(
  'rejects an invalid publication before transport send and keeps the session active',
  async (topic) => {
    const broker = peer();
    const client = await connectPortable(broker.transport, { clientId: 'invalid-topic' });
    await expect(client.publish(topic, 'payload')).rejects.toThrow('Invalid MQTT topic name');
    expect(broker.packets).toEqual([expect.objectContaining({ cmd: 'connect' })]);
    await client.publish('valid/topic', 'next');
    expect(broker.packets[1]).toMatchObject({ cmd: 'publish', topic: 'valid/topic' });
    expect(sentText(broker.packets[1])).toBe('next');
    await client.disconnect();
  },
);

test.each(['/', 'a//b', '$SYS/status', '😀', '\uFEFFtopic', 'a'.repeat(65_535), `${'é'.repeat(32_767)}a`])(
  'preserves a valid publication topic without normalization',
  async (topic) => {
    const broker = peer();
    const client = await connectPortable(broker.transport, { clientId: 'valid-topic' });
    await client.publish(topic, 'payload');
    expect(broker.packets[1]).toMatchObject({ cmd: 'publish', topic });
    await client.disconnect();
  },
);

test('invalid publication input cannot replace an established terminal failure', async () => {
  const broker = peer();
  const client = await connectPortable(broker.transport, { clientId: 'closed-invalid-topic' });
  const reason = new Error('connection retired');
  broker.close(reason);
  await expect(client.publish('#', 'payload')).rejects.toBe(reason);
  expect(broker.packets).toEqual([expect.objectContaining({ cmd: 'connect' })]);
});

test.each(['', 'a\u0000b', '\uD800', 'a'.repeat(65_536), 'é'.repeat(32_768), 'sport/#/score'])(
  'rejects an invalid subscription before sending and keeps the session active',
  async (filter) => {
    const broker = peer();
    const client = await connectPortable(broker.transport, { clientId: 'invalid-filter' });
    await expect(client.subscribe(filter)).rejects.toThrow('Invalid MQTT topic filter');
    expect(broker.packets).toEqual([expect.objectContaining({ cmd: 'connect' })]);
    await client.subscribe('valid/+');
    expect(broker.packets[1]).toMatchObject({ cmd: 'subscribe', messageId: 1 });
    const ping = client.ping();
    broker.receive({ cmd: 'pingresp' });
    await ping;
    await client.disconnect();
    expect(broker.packets[broker.packets.length - 1]).toMatchObject({ cmd: 'disconnect' });
  },
);

test('invalid subscription input cannot replace an established terminal failure', async () => {
  const broker = peer();
  const client = await connectPortable(broker.transport, { clientId: 'closed-invalid-filter' });
  const reason = new Error('connection retired');
  broker.close(reason);
  await expect(client.subscribe('a\u0000b')).rejects.toBe(reason);
  expect(broker.packets).toEqual([expect.objectContaining({ cmd: 'connect' })]);
});

test('a matching refused CONNACK owns the result before a synchronous trailing close', async () => {
  const broker = peer();
  broker.transport.send = async (packet: ReadonlyDeep<ClientPacket>) => {
    if (packet.cmd === 'connect') {
      broker.receive({ cmd: 'connack', sessionPresent: false, reasonCode: 135 });
      broker.close(new Error('trailing input closed'));
    }
    await Promise.resolve();
  };
  await expect(connectPortable(broker.transport, { clientId: 'refused-before-close' })).rejects.toMatchObject({
    message: 'MQTT acknowledgment refused',
    code: 'ERR_MQTT_REFUSED',
    reasonCode: 135,
  });
});

test('a later captured transport close cannot replace the first active failure', async () => {
  const broker = peer();
  const client = await connectPortable(broker.transport, { clientId: 'first-close-wins' });
  const reason = new Error('first transport failure');
  broker.close(reason);
  broker.close(new Error('later transport failure'));
  await expect(client.publish('a', 'late')).rejects.toBe(reason);
});

test.each([undefined, 0, 0x8e])('broker DISCONNECT %s owns the terminal result before native close', async (reasonCode) => {
  const broker = peer();
  const close = vi.spyOn(broker.transport, 'close');
  const onMessage = vi.fn<(packet: unknown) => void>();
  const client = await connectPortable(broker.transport, { clientId: 'broker-disconnect', onMessage });
  const pending = client.ping().catch((reason: unknown) => reason);
  broker.receive({ cmd: 'disconnect', reasonCode });
  const later = client.publish('a', 'late').catch((reason: unknown) => reason);
  expect(broker.packets).toHaveLength(2);
  broker.receive({ cmd: 'publish', topic: 'a', payload: utf8('suffix'), qos: 0, dup: false, retain: false });
  broker.receive({ cmd: 'disconnect', reasonCode: 0x80 });
  broker.close(new Error('trailing native close'));
  const reason = await pending;
  expect(reason).toMatchObject({
    message: 'MQTT broker disconnected',
    code: 'ERR_MQTT_BROKER_DISCONNECT',
    reasonCode: reasonCode ?? 0,
  });
  await expect(later).resolves.toBe(reason);
  await expect(client.subscribe('a')).rejects.toBe(reason);
  expect(onMessage).not.toHaveBeenCalled();
  expect(close).toHaveBeenCalledExactlyOnceWith(true);
});

test('broker DISCONNECT retires an idle session without a pending exchange', async () => {
  const broker = peer();
  const close = vi.spyOn(broker.transport, 'close');
  const client = await connectPortable(broker.transport, { clientId: 'idle-disconnect' });
  broker.receive({ cmd: 'disconnect' });
  await expect(client.publish('a', 'late')).rejects.toMatchObject({
    message: 'MQTT broker disconnected',
    code: 'ERR_MQTT_BROKER_DISCONNECT',
    reasonCode: 0,
  });
  expect(broker.packets).toHaveLength(1);
  expect(close).toHaveBeenCalledExactlyOnceWith(true);
});

test('DISCONNECT after CONNACK but before handoff rejects the opening attempt', async () => {
  const broker = peer();
  broker.transport.send = async () => {
    broker.receive({ cmd: 'connack', reasonCode: 0, sessionPresent: false });
    broker.receive({ cmd: 'disconnect', reasonCode: 0x8e });
    return Promise.resolve();
  };
  await expect(connectPortable(broker.transport, { clientId: 'opening-disconnect' })).rejects.toMatchObject({
    message: 'MQTT broker disconnected',
    code: 'ERR_MQTT_BROKER_DISCONNECT',
    reasonCode: 0x8e,
  });
});

function peer() {
  let receive: (packet: ReadonlyDeep<ReceivedPacket>) => void;
  let closed: (error: Readonly<Error>) => void;
  let rejectProtocolInput: NonNullable<Parameters<PacketTransport['listen']>[2]> | undefined;
  const packets: ReadonlyDeep<ClientPacket>[] = [];
  const sent: PacketTransport['send'] = async (packet: ReadonlyDeep<ClientPacket>) => {
    packets.push(packet);
    if (packet.cmd === 'connect') receive({ cmd: 'connack', sessionPresent: false, reasonCode: 0 });
    if (packet.cmd === 'subscribe') receive({ cmd: 'suback', messageId: packet.messageId, granted: [0] });
    if (packet.cmd === 'publish') receive(echo(packet));
    return Promise.resolve();
  };
  const transport: PacketTransport = {
    send: sent,
    listen(onPacket, onClose, onProtocolError) {
      receive = onPacket;
      closed = onClose;
      rejectProtocolInput = onProtocolError;
      return () => {};
    },
    async close() {},
  };
  return {
    transport,
    packets,
    // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The fixture hands `packet` to the session's packet listener, which becomes its owner and delivers it to the application, where the fields are writable (`PacketTopicIsWritable` in test/types/mutable-contracts.ts). The rule accepts only a read-only type, and that would be false for this parameter.
    receive: (packet: ReceivedPacket) => {
      receive(packet);
    },
    close: (error: Readonly<Error>) => {
      closed(error);
    },
    rejectProtocolInput(error: Readonly<ProtocolInputError>) {
      rejectProtocolInput?.(error);
    },
  };
}

test('completes the MQTT 5 QoS 0 tracer through an injected packet transport', async () => {
  const broker = peer();
  const { transport, packets } = broker;
  const messages: unknown[] = [];
  const client = await connectPortable(transport, {
    clientId: 'tracer',
    onMessage: (packet: Readonly<{ topic: string }>) => {
      messages.push(packet);
    },
  });
  await client.subscribe('tracer/echo');
  await client.publish.call(undefined, 'tracer/echo', 'hello');
  const pendingPing = client.ping.call(undefined);
  broker.receive({ cmd: 'pingresp' });
  await pendingPing;
  const closing = client.disconnect.call(undefined);
  expect(client.disconnect.call(undefined)).toBe(closing);
  await closing;

  expect(packets.map(({ cmd }: Readonly<{ cmd: string }>) => cmd)).toEqual([
    'connect',
    'subscribe',
    'publish',
    'pingreq',
    'disconnect',
  ]);
  expect(messages).toEqual([{ cmd: 'publish', qos: 0, topic: 'tracer/echo', payload: utf8('hello'), dup: false, retain: false }]);
});

test('settles a blocked publish with the transport failure before drain', async () => {
  const broker = peer();
  const client = await connectPortable(broker.transport, { clientId: 'tracer' });
  broker.transport.send = async () => new Promise(() => {});
  const published = client.publish('tracer/echo', 'hello');
  broker.close(new Error('closed before drain'));
  await expect(published).rejects.toThrow('closed before drain');
  await expect(client.publish('tracer/echo', 'again')).rejects.toThrow('closed before drain');
});

test.each([0, 1, 2, 3, 4, 5, 6, 7])('fences a retry %i microtasks after the ping timer fires', async (hops) => {
  vi.useFakeTimers();
  try {
    const { transport, packets } = peer();
    const client = await connectPortable(transport, { clientId: 'tracer', timeoutMs: 100 });
    const first = client.ping().catch((error: unknown) => error);
    vi.advanceTimersByTime(100);
    const retry = new Promise<void>((resolve, reject) => {
      let remaining = hops;
      const schedule = () => {
        if (remaining-- > 0) queueMicrotask(schedule);
        else client.ping().then(resolve, reject);
      };
      schedule();
    }).catch((error: unknown) => error);
    await Promise.all([first, retry]);
    expect(packets.map(({ cmd }: Readonly<{ cmd: string }>) => cmd)).toEqual(['connect', 'pingreq']);
  } finally {
    vi.useRealTimers();
  }
});

test('retires a ping whose transport write rejects after admitting bytes', async () => {
  const { transport, packets } = peer();
  const client = await connectPortable(transport, { clientId: 'tracer' });
  const writeError = new Error('could not confirm the write');
  transport.send = async (packet: ReadonlyDeep<ClientPacket>) => {
    packets.push(packet);
    return Promise.reject(writeError);
  };
  await expect(client.ping()).rejects.toBe(writeError);
  await expect(client.ping()).rejects.toBe(writeError);
  expect(packets.map(({ cmd }: Readonly<{ cmd: string }>) => cmd)).toEqual(['connect', 'pingreq']);
});

test('ignores a queued application frame delivered after transport failure', async () => {
  const broker = peer();
  const messages: unknown[] = [];
  const client = await connectPortable(broker.transport, {
    clientId: 'late-frame',
    onMessage: (packet: unknown) => {
      messages.push(packet);
    },
  });
  const reason = new Error('transport closed');
  broker.close(reason);
  broker.receive({ cmd: 'publish', topic: 'late', payload: utf8('late'), qos: 0, dup: false, retain: false });
  await expect(client.publish('late', 'reply')).rejects.toBe(reason);
  expect(messages).toEqual([]);
});

test('opt-in diagnostics include only connection state and packet commands', async () => {
  const broker = peer();
  const events: unknown[] = [];
  const client = await connectPortable(broker.transport, {
    clientId: 'private-client',
    username: 'private-user',
    password: Buffer.from('private-password'),
    onDiagnostic(event: unknown) {
      events.push(event);
    },
  });
  Reflect.apply(broker.receive, undefined, [{ cmd: 'private-unrecognized-command' }]);
  await client.publish('private/topic', 'private-payload');
  broker.receive({
    cmd: 'connack',
    sessionPresent: false,
    reasonCode: 0,
    reasonString: 'private-reason',
    userProperties: [['private-key', 'private-value']],
  });
  await expect(client.ping()).rejects.toMatchObject({ reasonCode: 0x82 });
  broker.close(new Error('private-failure'));
  expect(events).toEqual([
    { kind: 'packet', direction: 'inbound', command: 'connack' },
    { kind: 'packet', direction: 'outbound', command: 'connect' },
    { kind: 'connection', state: 'active' },
    { kind: 'packet', direction: 'inbound', command: 'publish' },
    { kind: 'packet', direction: 'outbound', command: 'publish' },
    { kind: 'connection', state: 'retired' },
    { kind: 'packet', direction: 'inbound', command: 'connack' },
    { kind: 'packet', direction: 'outbound', command: 'disconnect' },
  ]);
});

test.each(['throw', 'reject'])('a diagnostic observer can %s without replacing session outcomes', async (mode) => {
  const broker = peer();
  const observerFailure = new Error('observer failure');
  let calls = 0;
  const client = await connectPortable(broker.transport, {
    clientId: 'observer',
    onDiagnostic:
      mode === 'throw'
        ? () => {
            calls++;
            throw observerFailure;
          }
        : async () => {
            calls++;
            await Promise.reject(observerFailure);
          },
  });
  const pending = client.ping();
  broker.receive({ cmd: 'pingresp' });
  await pending;
  const terminal = new Error('transport failure');
  broker.close(terminal);
  await expect(client.ping()).rejects.toBe(terminal);
  expect(calls).toBeGreaterThan(0);
});

test('retirement during the active diagnostic rejects the connection with its first reason', async () => {
  const broker = peer();
  const failure = new Error('retired during diagnostics');
  const states: string[] = [];
  await expect(
    connectPortable(broker.transport, {
      clientId: 'diagnostic-retirement',
      onDiagnostic(event) {
        if (event.kind !== 'connection') return;
        states.push(event.state);
        if (event.state === 'active') broker.close(failure);
      },
    }),
  ).rejects.toBe(failure);
  expect(states).toEqual(['active', 'retired']);
});

test.each([1, 2] as const)('a transport that throws from send for a QoS %i publication ends the session once', async (qos) => {
  const broker = peer();
  const writes: string[] = [];
  const fault = new Error('writer fault');
  let closes = 0;
  const transport: PacketTransport = {
    ...broker.transport,
    // oxlint-disable-next-line typescript/promise-function-async -- Removing it would cost developer experience. The test needs a send that throws in the call, and an async function would return a rejected promise.
    send(packet) {
      writes.push(packet.cmd);
      if (packet.cmd === 'publish') throw fault;
      return broker.transport.send(packet);
    },
    async close(force) {
      closes++;
      await broker.transport.close(force);
    },
  };
  const client = await connectPortable(transport, { clientId: 'throwing-send' });
  await expect(client.publish('a', '', { qos })).rejects.toBe(fault);
  await expect(client.publish('b', '', { qos })).rejects.toBe(fault);
  expect(writes.filter((cmd) => cmd === 'publish')).toHaveLength(1);
  expect(closes).toBe(1);
});

test('a synchronous send failure reaches the session before diagnostics', async () => {
  const broker = peer();
  const original = new Error('write failed');
  const replacement = new Error('observer retired transport');
  const client = await connectPortable(broker.transport, {
    clientId: 'diagnostic-sync-send',
    onDiagnostic(event) {
      if (event.kind === 'packet' && event.direction === 'outbound' && event.command === 'pingreq') broker.close(replacement);
    },
  });
  broker.transport.send = () => {
    throw original;
  };
  await expect(client.ping()).rejects.toBe(original);
  await expect(client.ping()).rejects.toBe(original);
});

test('a rejected observer promise with an overridden catch cannot escape', async () => {
  const broker = peer();
  const overriddenCatch = vi.fn<() => never>(() => {
    throw new Error('overridden catch');
  });
  const onDiagnostic = vi.fn<(event: unknown) => void | Promise<void>>();
  onDiagnostic.mockReturnValue(Object.assign(Promise.reject(new Error('observer rejection')), { catch: overriddenCatch }));
  const client = await connectPortable(broker.transport, { clientId: 'rejecting-observer', onDiagnostic });
  await client.disconnect();
  expect(onDiagnostic).toHaveBeenCalled();
  expect(overriddenCatch).not.toHaveBeenCalled();
});

test.each([false, true])('keeps the opening QoS 1 retirement with diagnostics enabled = %s', async (enabled) => {
  const broker = peer();
  const failure = new Error('opening handler retired transport');
  const connecting = connectPortable(broker.transport, {
    clientId: 'opening-handler',
    onDiagnostic: enabled ? () => {} : undefined,
    onQosOneMessage() {
      broker.close(failure);
    },
  });
  broker.receive({ cmd: 'publish', topic: 'early', payload: utf8('message'), qos: 1, messageId: 1, dup: false, retain: false });
  await expect(connecting).rejects.toBe(failure);
});

test('reports local MQTT retirement once before the native close finishes', async () => {
  const broker = peer();
  const close = deferredEnd();
  vi.spyOn(broker.transport, 'close').mockImplementation(async () => close.promise);
  const onSessionEnd = vi.fn<(event: SessionEnd) => void>();
  const client = await connectPortable(broker.transport, { clientId: 'graceful-source-end', onSessionEnd });
  const disconnected = client.disconnect();
  expect(client.disconnect()).toBe(disconnected);
  await vi.waitFor(() => {
    expect(onSessionEnd).toHaveBeenCalledExactlyOnceWith({ kind: 'disconnect' });
  });
  const failure = new Error('native close timed out');
  close.reject(failure);
  await expect(disconnected).rejects.toBe(failure);
  expect(onSessionEnd).toHaveBeenCalledTimes(1);
});

test('reports the first failure when remote closure interrupts a local DISCONNECT write', async () => {
  const broker = peer();
  const onSessionEnd = vi.fn<(event: SessionEnd) => void>();
  const client = await connectPortable(broker.transport, { clientId: 'remote-source-end', onSessionEnd });
  const write = deferredEnd();
  const sent = vi.spyOn(broker.transport, 'send').mockImplementation(async () => write.promise);
  const reason = new Error('remote closure');
  const result = client.disconnect().catch((error: unknown) => error);
  await vi.waitFor(() => {
    expect(sent).toHaveBeenCalledExactlyOnceWith({ cmd: 'disconnect' });
  });
  broker.close(reason);
  broker.close(new Error('later close'));
  write.resolve();
  await expect(result).resolves.toBe(reason);
  expect(onSessionEnd).toHaveBeenCalledExactlyOnceWith({ kind: 'error', error: reason });
  const event = onSessionEnd.mock.calls[0]?.[0];
  expect(event?.kind === 'error' && event.error).toBe(reason);
});

test.each(['throw', 'reject'] as const)('isolates an observer that fails by %s', async (mode) => {
  const broker = peer();
  const observerFailure = new Error('application observer failure');
  const onSessionEnd = vi.fn<(event: SessionEnd) => void | Promise<void>>();
  if (mode === 'throw') {
    onSessionEnd.mockImplementation(() => {
      throw observerFailure;
    });
  } else onSessionEnd.mockRejectedValue(observerFailure);
  const client = await connectPortable(broker.transport, { clientId: 'source-end-observer-failure', onSessionEnd });
  const reason = new Error('disconnect write failed');
  vi.spyOn(broker.transport, 'send').mockRejectedValue(reason);
  await expect(client.disconnect()).rejects.toBe(reason);
  expect(onSessionEnd).toHaveBeenCalledExactlyOnceWith({ kind: 'error', error: reason });
});

test('reports a CONNECT write failure that retires the portable attempt', async () => {
  const broker = peer();
  const onSessionEnd = vi.fn<(event: SessionEnd) => void>();
  const reason = new Error('CONNECT write failed');
  vi.spyOn(broker.transport, 'send').mockRejectedValue(reason);
  await expect(connectPortable(broker.transport, { clientId: 'source-end-before-handoff', onSessionEnd })).rejects.toBe(reason);
  expect(onSessionEnd).toHaveBeenCalledExactlyOnceWith({ kind: 'error', error: reason });
});

test('starts the protocol DISCONNECT notice before a session observer can reenter', async () => {
  const broker = peer();
  const order: string[] = [];
  const client = await connectPortable(broker.transport, {
    clientId: 'source-end-notice',
    onSessionEnd: () => {
      order.push('observer');
    },
  });
  vi.spyOn(broker.transport, 'send').mockImplementation(async () => {
    order.push('send');
    await Promise.resolve();
  });
  const ping = client.ping();
  broker.rejectProtocolInput(new ProtocolInputError('malformed acknowledgment', 0x81));
  await expect(ping).rejects.toThrow('malformed acknowledgment');
  expect(order).toEqual(['send', 'send', 'observer']);
});

function deferredEnd() {
  return Promise.withResolvers<void>();
}

test('synchronous listen failure keeps its first cause when listener cleanup throws', async () => {
  const broker = peer();
  const first = new Error('transport was already closed');
  const cleanup = vi.fn<() => never>(() => {
    throw new Error('listener cleanup failed');
  });
  const close = vi.spyOn(broker.transport, 'close');
  let cleanupsAtNotice = 0;
  const onSessionEnd = vi.fn<(event: SessionEnd) => void>(() => {
    cleanupsAtNotice = cleanup.mock.calls.length;
  });
  broker.transport.listen = (_onPacket, onClose) => {
    onClose(first);
    return cleanup;
  };
  await expect(connectPortable(broker.transport, { clientId: 'source-end-sync-close', onSessionEnd })).rejects.toBe(first);
  expect(close).toHaveBeenCalledExactlyOnceWith(true);
  expect(cleanupsAtNotice).toBe(1);
  expect(onSessionEnd).toHaveBeenCalledExactlyOnceWith({ kind: 'error', error: first });
});
