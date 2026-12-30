import { expect, test, vi } from 'vitest';
import { createBrowserClient } from '../src/browser.js';
import { createTcpClient, type TcpClientOptions } from '../src/index.js';
import { createWebSocketClient } from '../src/ws.js';
import type { ClientDiagnostic } from '../src/diagnostics.js';
import { ProtocolInputError } from '../src/protocolInputError.js';
import { startTcpPacketPeer } from './experiments/tcp-packet-peer.js';
import { startWebSocketPacketPeer } from './experiments/websocket-packet-peer.js';

const adapters = ['tcp', 'node-websocket', 'browser'] as const;
type Adapter = (typeof adapters)[number];

async function openPeer(
  adapter: Adapter,
  reply: readonly number[],
  onMessage: (packet: unknown) => void,
  extra: Readonly<Pick<TcpClientOptions, 'inboundTopicAliasMaximum' | 'onDiagnostic'>> = {},
) {
  const peer = await (adapter === 'tcp'
    ? startTcpPacketPeer('fixed-reply', reply)
    : startWebSocketPacketPeer('fixed-reply', reply));
  const options = { clientId: 'topic-test', onMessage, timeoutMs: 1000, ...extra };
  return {
    close: peer.close,
    disconnectReasons: peer.disconnectReasons,
    connects: peer.connects,
    open: async () => {
      if ('host' in peer) return createTcpClient({ ...peer, ...options }).connect();
      if (adapter === 'browser') return createBrowserClient({ ...peer, ...options }).connect();
      return createWebSocketClient({ ...peer, ...options }).connect();
    },
  };
}

function aliased(topic: string, alias: number, payload = 0x61): number[] {
  const bytes = Buffer.from(topic);
  return [0x30, 7 + bytes.length, bytes.length >> 8, bytes.length & 255, ...bytes, 3, 0x23, alias >> 8, alias & 255, payload];
}

test.each(adapters)('%s advertises its cap and resolves new and replaced bindings in wire order', async (adapter) => {
  const onMessage = vi.fn<(packet: unknown) => void>();
  const onDiagnostic = vi.fn<(event: ClientDiagnostic) => void>();
  const peer = await openPeer(
    adapter,
    [...aliased('温度', 65_535), ...aliased('', 65_535, 0x62), ...aliased('new', 65_535), ...aliased('', 65_535, 0x63), 0xd0, 0],
    onMessage,
    { inboundTopicAliasMaximum: 65_535, onDiagnostic },
  );
  try {
    const client = await peer.open();
    await client.ping();
    expect(peer.connects[0]?.properties?.topicAliasMaximum).toBe(65_535);
    expect(onMessage.mock.calls.map(([packet]: readonly [unknown]) => packet)).toMatchObject([
      { topic: '温度' },
      { topic: '温度' },
      { topic: 'new' },
      { topic: 'new' },
    ]);
    for (const [packet] of onMessage.mock.calls) expect(packet).not.toHaveProperty('topicAlias');
    expect(
      onDiagnostic.mock.calls.filter(
        ([event]: readonly [ClientDiagnostic]) => event.kind === 'packet' && event.command === 'publish',
      ),
    ).toHaveLength(4);
    await client.disconnect();
  } finally {
    await peer.close();
  }
});

test.each([
  { label: 'zero', topic: 'valid', alias: 0, reasonCode: 0x94 },
  { label: 'above cap', topic: 'valid', alias: 3, reasonCode: 0x94 },
  { label: 'unbound', topic: '', alias: 2, reasonCode: 0x82 },
  { label: 'wildcard binding', topic: 'bad/#', alias: 2, reasonCode: 0x82 },
] as const)('rejects $label before diagnostics or delivery and fences the suffix', async ({ topic, alias, reasonCode }) => {
  const onMessage = vi.fn<(packet: unknown) => void>();
  const onDiagnostic = vi.fn<(event: ClientDiagnostic) => void>();
  const peer = await openPeer('tcp', [...aliased('prefix', 1), ...aliased(topic, alias), ...aliased('', 1), 0xd0, 0], onMessage, {
    inboundTopicAliasMaximum: 2,
    onDiagnostic,
  });
  try {
    const client = await peer.open();
    const failure = await client.ping().catch((reason: unknown) => reason);
    expect(failure).toMatchObject({ reasonCode });
    await expect(client.ping()).rejects.toBe(failure);
    await expect.poll(() => peer.disconnectReasons).toEqual([reasonCode]);
    expect(onMessage).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({ topic: 'prefix' }));
    expect(
      onDiagnostic.mock.calls.filter(
        ([event]: readonly [ClientDiagnostic]) => event.kind === 'packet' && event.command === 'publish',
      ),
    ).toHaveLength(1);
  } finally {
    await peer.close();
  }
});

test('advertises Topic Alias Maximum 32 by default and omits it when set to 0', async () => {
  const defaultPeer = await openPeer(
    'tcp',
    [...aliased('default/topic', 32), ...aliased('', 32, 0x62), 0xd0, 0],
    vi.fn<(packet: unknown) => void>(),
  );
  try {
    const client = await defaultPeer.open();
    await client.ping();
    expect(defaultPeer.connects[0]?.properties?.topicAliasMaximum).toBe(32);
    await client.disconnect();
  } finally {
    await defaultPeer.close();
  }
  const disabledPeer = await openPeer('tcp', [0xd0, 0], vi.fn<(packet: unknown) => void>(), { inboundTopicAliasMaximum: 0 });
  try {
    const client = await disabledPeer.open();
    expect(disabledPeer.connects[0]?.properties?.topicAliasMaximum).toBeUndefined();
    await client.disconnect();
  } finally {
    await disabledPeer.close();
  }
});

test.each(adapters)('%s rejects alias 33 above the default cap 32 before delivery', async (adapter) => {
  const onMessage = vi.fn<(packet: unknown) => void>();
  const peer = await openPeer(adapter, [...aliased('over', 33), ...aliased('after', 1), 0xd0, 0], onMessage);
  try {
    const client = await peer.open();
    const failure = await client.ping().catch((reason: unknown) => reason);
    expect(failure).toMatchObject({ reasonCode: 0x94 });
    expect(onMessage).not.toHaveBeenCalled();
    await expect(client.ping()).rejects.toBe(failure);
    await expect.poll(() => peer.disconnectReasons).toEqual([0x94]);
  } finally {
    await peer.close();
  }
});

test.each([-1, 65_536, 1.5, Number.NaN])(
  'rejects invalid inbound cap %s before opening a socket',
  async (inboundTopicAliasMaximum) => {
    const peer = await openPeer('tcp', [], vi.fn<(packet: unknown) => void>(), { inboundTopicAliasMaximum });
    try {
      await expect(peer.open()).rejects.toMatchObject({ code: 'ERR_MQTT_INVALID_ARGUMENT' });
      expect(peer.connects).toHaveLength(0);
    } finally {
      await peer.close();
    }
  },
);

test('does not carry bindings to a replacement network connection', async () => {
  const onMessage = vi.fn<(packet: unknown) => void>();
  const options = { inboundTopicAliasMaximum: 1 };
  const first = await openPeer('tcp', [...aliased('bound', 1), ...aliased('', 1), 0xd0, 0], onMessage, options);
  try {
    const client = await first.open();
    await client.ping();
    expect(onMessage).toHaveBeenCalledTimes(2);
    await client.disconnect();
  } finally {
    await first.close();
  }
  const next = await openPeer('tcp', [...aliased('', 1), 0xd0, 0], onMessage, options);
  try {
    const client = await next.open();
    await expect(client.ping()).rejects.toMatchObject({ reasonCode: 0x82 });
    await expect.poll(() => next.disconnectReasons).toEqual([0x82]);
    expect(onMessage).toHaveBeenCalledTimes(2);
  } finally {
    await next.close();
  }
});

test.each(
  adapters.flatMap((adapter) =>
    [
      { kind: 'overlong UTF-8', bytes: [0x30, 5, 0, 2, 0xc0, 0x80, 0] },
      { kind: 'NUL', bytes: [0x30, 4, 0, 1, 0, 0] },
      { kind: 'a truncated length field', bytes: [0x30, 1, 0] },
      { kind: 'truncated topic bytes', bytes: [0x30, 3, 0, 2, 0x61] },
    ].map(({ kind, bytes }: Readonly<{ kind: string; bytes: readonly number[] }>) => ({ adapter, kind, bytes })),
  ),
)(
  '$adapter rejects a PUBLISH topic containing $kind before delivery',
  async ({ adapter, bytes }: Readonly<{ adapter: Adapter; bytes: readonly number[] }>) => {
    const onMessage = vi.fn<(packet: unknown) => void>();
    const peer = await openPeer(adapter, [...bytes, 0xd0, 0], onMessage);
    try {
      const client = await peer.open();
      const failure = await client.ping().catch((reason: unknown) => reason);
      expect(onMessage).not.toHaveBeenCalled();
      if (!(failure instanceof Error)) throw new Error('Expected malformed topic rejection');
      expect(failure.message).toMatch(/utf-8|truncated mqtt/i);
      await expect(client.ping()).rejects.toBe(failure);
    } finally {
      await peer.close();
    }
  },
);

test.each(adapters)('%s preserves well-formed Unicode and leaves binary payload opaque', async (adapter) => {
  const onMessage = vi.fn<(packet: unknown) => void>();
  const reply = [0x30, 15, 0, 10, 0xef, 0xbb, 0xbf, 0xef, 0xbf, 0xbd, 0xf0, 0x9f, 0x98, 0x80, 0, 0xc0, 0x80, 0xd0, 0];
  const peer = await openPeer(adapter, reply, onMessage);
  try {
    const client = await peer.open();
    await client.ping();
    const packet = onMessage.mock.calls[0]?.[0];
    expect(packet).toMatchObject({ topic: '\ufeff\ufffd😀' });
    expect(packet).toHaveProperty('payload');
    const payload = typeof packet === 'object' && packet !== null && 'payload' in packet ? packet.payload : undefined;
    expect(payload instanceof Uint8Array && Array.from(payload)).toEqual([0xc0, 0x80]);
    await client.disconnect();
  } finally {
    await peer.close();
  }
});

test.each(
  adapters.flatMap((adapter) =>
    [
      { topic: 'empty', bytes: [0x30, 3, 0, 0, 0] },
      { topic: 'single-level wildcard', bytes: [0x30, 4, 0, 1, 0x2b, 0] },
      { topic: 'multi-level wildcard', bytes: [0x30, 6, 0, 3, 0x61, 0x2f, 0x23, 0] },
    ].map((vector: Readonly<{ topic: string; bytes: readonly number[] }>) => ({ adapter, ...vector })),
  ),
)(
  '$adapter rejects a broker PUBLISH with an $topic Topic Name',
  async ({ adapter, bytes }: Readonly<{ adapter: Adapter; bytes: readonly number[] }>) => {
    const onMessage = vi.fn<(packet: unknown) => void>();
    const prefix = [0x30, 4, 0, 1, 0x61, 0];
    const suffix = [0x30, 4, 0, 1, 0x62, 0, 0xd0, 0];
    const peer = await openPeer(adapter, [...prefix, ...bytes, ...suffix], onMessage);
    try {
      const client = await peer.open();
      const failure = await client.ping().catch((reason: unknown) => reason);
      expect(failure).toMatchObject({ reasonCode: 0x82 });
      expect(onMessage).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({ topic: 'a' }));
      await expect(client.ping()).rejects.toBe(failure);
      await expect.poll(() => peer.disconnectReasons).toEqual([0x82]);
    } finally {
      await peer.close();
    }
  },
);

test.each(
  adapters.flatMap((adapter) =>
    [
      { alias: 'zero', bytes: [0x30, 7, 0, 1, 0x61, 3, 0x23, 0, 0] },
      { alias: 'one', bytes: [0x30, 7, 0, 1, 0x61, 3, 0x23, 0, 1] },
      { alias: 'maximum', bytes: [0x30, 7, 0, 1, 0x61, 3, 0x23, 0xff, 0xff] },
      { alias: 'one with an empty name', bytes: [0x30, 6, 0, 0, 3, 0x23, 0, 1] },
    ].map((vector: Readonly<{ alias: string; bytes: readonly number[] }>) => ({ adapter, ...vector })),
  ),
)(
  '$adapter rejects unnegotiated alias $alias before delivery when inbound aliases are disabled',
  async ({ adapter, bytes }: Readonly<{ adapter: Adapter; bytes: readonly number[] }>) => {
    const onMessage = vi.fn<(packet: unknown) => void>();
    const peer = await openPeer(adapter, [...bytes, 0x30, 4, 0, 1, 0x62, 0, 0xd0, 0], onMessage, {
      inboundTopicAliasMaximum: 0,
    });
    try {
      const client = await peer.open();
      const failure = await client.ping().catch((reason: unknown) => reason);
      expect(failure).toMatchObject({ reasonCode: 0x94 });
      expect(onMessage).not.toHaveBeenCalled();
      await expect(client.ping()).rejects.toBe(failure);
      await expect.poll(() => peer.disconnectReasons).toEqual([0x94]);
    } finally {
      await peer.close();
    }
  },
);

test.each(adapters)('%s rejects duplicate Topic Alias properties before delivery', async (adapter) => {
  const onMessage = vi.fn<(packet: unknown) => void>();
  const reply = [0x30, 10, 0, 1, 0x61, 6, 0x23, 0, 1, 0x23, 0, 1, 0xd0, 0];
  const peer = await openPeer(adapter, reply, onMessage);
  try {
    const client = await peer.open();
    const failure = await client.ping().catch((reason: unknown) => reason);
    if (!(failure instanceof ProtocolInputError)) throw new Error('Expected coded duplicate-alias rejection');
    expect([0x82, 0x94]).toContain(failure.reasonCode);
    expect(onMessage).not.toHaveBeenCalled();
    await expect(client.ping()).rejects.toBe(failure);
    await expect.poll(() => peer.disconnectReasons).toEqual([failure.reasonCode]);
  } finally {
    await peer.close();
  }
});
