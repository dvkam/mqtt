import { expect, test } from 'vitest';
import type { ByteInbound, ByteTransport } from '../src/byteTransport.js';
import { encodePacket, PacketDecoder, type ClientPacket } from '../src/codec.js';
import { createTransportClient } from '../src/portableClient.js';
import type { ReceivedMessage } from '../src/session.js';
import { matchesTopic } from '../src/subscriptionRoutes.js';
import type { ReadonlyBytes, ReadonlyDeep } from '../src/util/bytes.js';
import { settle } from './experiments/exchange-broker.js';
import { random } from './experiments/random.js';

// A seeded random walk of a session that subscribes, replaces handlers, unsubscribes and receives. The broker reads each
// command and the client reads each packet at a random later step, in order. The checks use only what the application
// can observe: which handler got which message, and when its own calls settled.

const filters = ['a/b', 'a/+', 'a/#', '+/b', '#', 'c'];
const topics = ['a/b', 'a/c', 'a', 'c', 'x/b'];

/** How the broker delivers a message that matches several subscriptions (MQTT 5 section 3.3.4). */
const copyModes = ['one copy with every identifier', 'a copy for each subscription', 'one copy without identifiers'] as const;
type CopyMode = (typeof copyModes)[number];

interface Handler {
  readonly name: string;
  readonly filter: string;
  /** Whether `subscribe()` resolved. */
  accepted: boolean;
  /** Whether a later command for the filter was sent. */
  changing: boolean;
  /** Whether a later command for the filter succeeded. */
  ended: boolean;
}

interface Held {
  readonly identifier: number | undefined;
  readonly qos: 0 | 1;
}

interface Message {
  readonly topic: string;
  copies: number;
  /** The handlers that must get it once: accepted before the publication, and without a later command until it arrived. */
  steady: readonly Handler[];
  /** Whether the client read a copy. */
  arrived: boolean;
  /** The handlers whose subscription had ended when the first copy arrived. They must not get it. */
  ended: readonly Handler[];
  readonly calls: string[];
}

interface Outcome {
  readonly violations: readonly string[];
  readonly delivered: number;
  readonly toSeveral: number;
  readonly toOptions: number;
}

async function walk(seed: number, mode: CopyMode, plain: boolean): Promise<Outcome> {
  const next = random(seed);
  const below = (limit: number): number => Math.floor(next() * limit);
  const violations: string[] = [];
  const identified = mode !== 'one copy without identifiers';
  const commands: ClientPacket[] = [];
  const stream: { bytes: Uint8Array; message?: Message }[] = [];
  const held = new Map<string, Held>();
  let inbound: ByteInbound | undefined;
  let acknowledged = 0;
  const transport: ByteTransport = {
    name: 'Seeded broker',
    async open(opened: Readonly<ByteInbound>) {
      const decoder = new PacketDecoder();
      inbound = opened;
      return Promise.resolve({
        bufferedBytes: 0,
        async write(bytes: ReadonlyBytes) {
          for (const packet of decoder.push(bytes)) {
            if (packet.cmd === 'connect')
              opened.bytes(
                encodePacket({
                  cmd: 'connack',
                  sessionPresent: false,
                  reasonCode: 0,
                  subscriptionIdentifiersAvailable: identified,
                }),
              );
            if (packet.cmd === 'subscribe' || packet.cmd === 'unsubscribe') commands.push(packet);
            if (packet.cmd === 'puback') acknowledged++;
          }
          return Promise.resolve();
        },
        async close() {},
      });
    },
  };

  const messages: Message[] = [];
  const text = new TextDecoder();
  const receive = (handler: Readonly<Handler> | undefined, received: ReadonlyDeep<ReceivedMessage>): void => {
    const message = messages[Number(text.decode(received.payload))];
    if (message === undefined) violations.push('unknown message');
    message?.calls.push(handler?.name ?? 'options');
    if (handler === undefined) return;
    if (message?.ended.includes(handler) === true) violations.push(handler.name + ' got a message from after its subscription');
    if (!matchesTopic(handler.filter, received.topic)) violations.push(handler.name + ' does not match ' + received.topic);
  };
  const onMessage = (message: ReadonlyDeep<ReceivedMessage>): void => {
    receive(undefined, message);
  };
  const session = await createTransportClient(transport, {
    clientId: 'seeded',
    receiveMaximum: 65_535,
    onMessage,
  }).connect();

  const handlers: Handler[] = [];
  const settled: Promise<void>[] = [];
  const change = (filter: string): void => {
    const earlier = handlers.filter((handler: Readonly<Handler>) => handler.filter === filter);
    for (const handler of earlier) handler.changing = true;
    // The command can end a handler before a message on its way arrives. A message that arrived keeps its handlers.
    for (const message of messages)
      if (!message.arrived) message.steady = message.steady.filter(({ changing }: Readonly<Handler>) => !changing);
    const end = (): void => {
      for (const handler of earlier) handler.ended = true;
    };
    const kind = below(plain ? 4 : 3);
    if (kind === 0) {
      settled.push(session.unsubscribe(filter).then(end));
      return;
    }
    if (kind === 3) {
      settled.push(session.subscribe(filter).then(end, () => {}));
      return;
    }
    const handler: Handler = { name: 'handler ' + String(handlers.length), filter, accepted: false, changing: false, ended: false };
    handlers.push(handler);
    const slow = below(2) === 0;
    settled.push(
      session
        .subscribe(filter, {
          qos: below(2) === 0 ? 0 : 1,
          async onMessage(message: ReadonlyDeep<ReceivedMessage>) {
            receive(handler, message);
            if (slow) await settle();
          },
        })
        .then(
          () => {
            handler.accepted = true;
            end();
          },
          () => {
            handler.ended = true;
          },
        ),
    );
  };

  let packetId = 0;
  let acknowledgeable = 0;
  const publish = (): void => {
    const topic = topics[below(topics.length)] ?? 'a';
    const matching = [...held]
      .filter(([filter]: readonly [string, unknown]) => matchesTopic(filter, topic))
      .map(([, subscription]: readonly [string, Held]) => subscription);
    if (matching.length === 0) return;
    const message: Message = {
      topic,
      copies: 0,
      steady: handlers.filter(
        ({ filter, accepted, changing, ended }: Readonly<Handler>) =>
          accepted && !changing && !ended && matchesTopic(filter, topic),
      ),
      arrived: false,
      ended: [],
      calls: [],
    };
    const payload = new TextEncoder().encode(String(messages.push(message) - 1));
    const send = (qos: 0 | 1, identifiers: readonly number[]): void => {
      message.copies++;
      const fields = {
        cmd: 'publish',
        topic,
        payload,
        ...(identifiers.length === 0 ? {} : { subscriptionIdentifiers: identifiers }),
      } as const;
      if (qos === 1) acknowledgeable++;
      packetId = (packetId % 65_535) + 1;
      stream.push({ bytes: encodePacket(qos === 0 ? fields : { ...fields, qos, messageId: packetId }), message });
    };
    const identifiers = matching.flatMap(({ identifier }: Held) => (identifier === undefined ? [] : [identifier]));
    if (mode === 'a copy for each subscription')
      for (const { identifier, qos } of matching) send(qos, identifier === undefined ? [] : [identifier]);
    else send(matching.some(({ qos }: Held) => qos === 1) ? 1 : 0, identifiers);
  };

  const brokerReads = (): void => {
    const packet = commands.shift();
    if (packet?.cmd !== 'subscribe' && packet?.cmd !== 'unsubscribe') return;
    const { cmd, messageId } = packet;
    const [filter = ''] = packet.topics;
    const refused = below(6) === 0;
    if (cmd === 'unsubscribe') {
      const known = held.has(filter);
      if (!refused) held.delete(filter);
      stream.push({ bytes: encodePacket({ cmd: 'unsuback', messageId, granted: [refused ? 0x83 : known ? 0 : 0x11] }) });
      return;
    }
    const { qos = 0, subscriptionIdentifier: identifier } = packet;
    if (!refused) held.set(filter, { identifier, qos: qos === 0 ? 0 : 1 });
    // The broker may send matching messages before the SUBACK.
    if (!refused && below(3) === 0) publish();
    stream.push({ bytes: encodePacket({ cmd: 'suback', messageId, granted: [refused ? 0x80 : qos] }) });
  };

  const clientReads = async (): Promise<void> => {
    // Several packets can arrive in one chunk.
    const chunk = stream.splice(0, 1 + below(4));
    for (const { message } of chunk) {
      if (message === undefined || message.arrived) continue;
      message.arrived = true;
      message.ended = handlers.filter(({ ended }: Readonly<Handler>) => ended);
    }
    inbound?.bytes(Uint8Array.from(chunk.flatMap(({ bytes }: ReadonlyDeep<{ bytes: Uint8Array }>) => [...bytes])));
    if (below(2) === 0) await settle();
  };

  for (let step = 0; step < 120; step++) {
    const action = below(10);
    if (action < 2) change(filters[below(filters.length)] ?? 'a');
    else if (action < 4) brokerReads();
    else if (action < 7) publish();
    else await clientReads();
  }
  while (commands.length > 0) brokerReads();
  while (stream.length > 0) await clientReads();
  await Promise.all(settled.map(async (operation: Readonly<Promise<void>>) => operation.catch(() => {})));
  for (let turn = 0; turn < 2000 && acknowledged < acknowledgeable; turn++) await settle();
  if (acknowledged !== acknowledgeable)
    violations.push(String(acknowledged) + ' of ' + String(acknowledgeable) + ' messages acknowledged');

  let toSeveral = 0;
  let toOptions = 0;
  for (const [index, { copies, steady, calls }] of messages.entries()) {
    const label = 'message ' + String(index) + ': ';
    if (calls.length < copies) violations.push(label + 'a copy reached no handler');
    const names = new Set(calls);
    for (const { name } of steady) {
      const count = calls.filter((call) => call === name).length;
      if (count !== 1) violations.push(label + name + ' got it ' + String(count) + ' times');
    }
    for (const name of names)
      if (name !== 'options' && calls.filter((call) => call === name).length > 1) violations.push(label + name + ' got it twice');
    if (names.size > 1) toSeveral++;
    if (names.has('options')) toOptions++;
  }
  await session.disconnect();
  return { violations, delivered: messages.length, toSeveral, toOptions };
}

test.each(copyModes)('every message reaches the right handlers when the broker sends %s', async (mode) => {
  const totals = { delivered: 0, toSeveral: 0, toOptions: 0 };
  for (let seed = 1; seed <= 150; seed++) {
    // Without identifiers, a message for a subscription without a handler also goes to the handlers that match it.
    const outcome = await walk(seed, mode, true);
    expect({ seed, violations: outcome.violations }).toEqual({ seed, violations: [] });
    totals.delivered += outcome.delivered;
    totals.toSeveral += outcome.toSeveral;
    totals.toOptions += outcome.toOptions;
  }
  // The walks reach the interesting cases.
  expect(totals.delivered).toBeGreaterThan(2000);
  expect(totals.toSeveral).toBeGreaterThan(300);
  expect(totals.toOptions).toBeGreaterThan(100);
});
