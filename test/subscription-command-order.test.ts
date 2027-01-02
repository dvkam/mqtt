import { expect, test } from 'vitest';
import type { ByteInbound, ByteTransport } from '../src/byteTransport.js';
import { createSessionState } from '../src/sessionState.js';
import type { ClientSession } from '../src/session.js';
import { createTransportClient } from '../src/portableClient.js';
import { encodePacket, PacketDecoder, type ClientPacket } from '../src/wireCodec.js';
import type { ReadonlyBytes } from '../src/util/bytes.js';

// The client reads properties of a transport before it writes a command. A transport can call the session at that moment. Its own
// command then reaches the broker first, although the application made the other call first. The broker handles commands in
// the order in which it gets them (MQTT 5 section 4.6), so the command that was written last decides who gets a message.

type Command = 'handler' | 'plain' | 'unsubscribe';
type Written = Extract<ClientPacket, { cmd: 'subscribe' | 'unsubscribe' }>;
const commands: readonly Command[] = ['handler', 'plain', 'unsubscribe'];
const filter = 'a';

interface Setup {
  /** What the transport calls while the client reads the property `hook`. */
  readonly nested: Command;
  readonly outer: Command;
  /** Whether the filter already has a handler. */
  readonly earlier: boolean;
  readonly identifiers: boolean;
  readonly hook: 'bufferedBytes' | 'frameOverhead' | 'write';
}
const setups = (['bufferedBytes', 'frameOverhead', 'write'] as const).flatMap((hook) =>
  [true, false].flatMap((identifiers) =>
    [true, false].flatMap((earlier) =>
      commands.flatMap((nested) => commands.map((outer): Setup => ({ hook, identifiers, earlier, nested, outer }))),
    ),
  ),
);

async function open(setup: Setup) {
  const { hook, identifiers } = setup;
  const received: string[] = [];
  const written: Written[] = [];
  const state = createSessionState();
  let inbound: ByteInbound | undefined;
  let connections = 0;
  let duringRoom: (() => void) | undefined;
  const askForRoom = (at: Setup['hook']): number => {
    const call = at === hook ? duringRoom : undefined;
    if (call !== undefined) {
      duringRoom = undefined;
      call();
    }
    return 0;
  };
  const transport: ByteTransport = {
    name: 'Nested calls',
    async open(opened: Readonly<ByteInbound>) {
      const decoder = new PacketDecoder();
      inbound = opened;
      return Promise.resolve({
        get bufferedBytes() {
          return askForRoom('bufferedBytes');
        },
        frameOverhead: () => askForRoom('frameOverhead'),
        get write() {
          askForRoom('write');
          return write;
        },
        async close() {},
      });
      async function write(bytes: ReadonlyBytes) {
        for (const packet of decoder.push(bytes)) {
          if (packet.cmd === 'connect')
            opened.bytes(
              encodePacket({
                cmd: 'connack',
                sessionPresent: connections++ > 0,
                reasonCode: 0,
                subscriptionIdentifiersAvailable: identifiers,
              }),
            );
          if (packet.cmd === 'subscribe' || packet.cmd === 'unsubscribe') written.push(packet);
        }
        return Promise.resolve();
      }
    },
  };
  const connect = async () =>
    createTransportClient(transport, {
      clientId: 'nested',
      cleanStart: connections === 0,
      sessionState: state,
      sessionExpiryInterval: 60,
      onMessage() {
        received.push('options');
      },
    }).connect();
  const run = async (session: Readonly<Pick<ClientSession, 'subscribe' | 'unsubscribe'>>, command: Command, name: string) => {
    if (command === 'unsubscribe') await session.unsubscribe(filter);
    else if (command === 'plain') await session.subscribe(filter);
    else
      await session.subscribe(filter, {
        onMessage() {
          received.push(name);
        },
      });
  };
  const answer = (packet: Readonly<Pick<Written, 'cmd' | 'messageId'>>, accepted: boolean) => {
    const granted = [accepted ? 0 : 0x80];
    inbound?.bytes(encodePacket({ cmd: packet.cmd === 'subscribe' ? 'suback' : 'unsuback', messageId: packet.messageId, granted }));
  };
  /** The broker sends a message for the last accepted SUBSCRIBE, and the result names who got it. */
  const receiver = (subscription: Readonly<Written> | undefined) => {
    const identifier = subscription?.cmd === 'subscribe' ? subscription.subscriptionIdentifier : undefined;
    inbound?.bytes(
      encodePacket({
        cmd: 'publish',
        topic: filter,
        payload: new Uint8Array(),
        ...(identifier === undefined ? {} : { subscriptionIdentifiers: [identifier] }),
      }),
    );
    return received.splice(0);
  };
  const session = await connect();
  if (setup.earlier) {
    const done = run(session, 'handler', 'earlier');
    const [first] = written;
    if (first !== undefined) answer(first, true);
    await done;
  }
  const before = written.length;
  const calls: Promise<void>[] = [];
  duringRoom = () => {
    calls.push(run(session, setup.nested, 'nested'));
  };
  calls.push(run(session, setup.outer, 'outer'));
  const settled = Promise.allSettled(calls);
  const [nested, outer] = written.slice(before);
  if (nested === undefined || outer === undefined) throw new Error('Expected two commands');
  return {
    answer,
    receiver,
    settled,
    nested,
    outer,
    earlier: setup.earlier ? written[0] : undefined,
    reconnect: async () => {
      inbound?.end();
      await settled;
      await connect();
    },
  };
}

const named = (command: Command, name: string): string => (command === 'handler' ? name : 'options');

test.each(setups)(
  'the command written last decides with $hook, identifiers $identifiers, earlier $earlier, $nested inside $outer',
  async (setup) => {
    for (const order of ['in order', 'reversed'] as const)
      for (const [nestedAccepted, outerAccepted] of [
        [true, true],
        [true, false],
        [false, true],
        [false, false],
      ] as const) {
        const { answer, receiver, settled, nested, outer, earlier } = await open(setup);
        const answers = [
          { packet: nested, accepted: nestedAccepted },
          { packet: outer, accepted: outerAccepted },
        ];
        if (order === 'reversed') answers.reverse();
        for (const { packet, accepted } of answers) answer(packet, accepted);
        await settled;
        const [expected, subscription] = outerAccepted
          ? [named(setup.outer, 'outer'), outer]
          : nestedAccepted
            ? [named(setup.nested, 'nested'), nested]
            : [setup.earlier ? 'earlier' : 'options', earlier];
        expect([order, nestedAccepted, outerAccepted, receiver(subscription)]).toEqual([
          order,
          nestedAccepted,
          outerAccepted,
          [expected],
        ]);
      }
  },
);

test.each(setups)(
  'a lost connection keeps the handler written last with $hook, identifiers $identifiers, earlier $earlier, $nested inside $outer',
  async (setup) => {
    const { receiver, reconnect, nested, outer, earlier } = await open(setup);
    await reconnect();
    // The client cannot know whether the broker accepted a command without an answer. An accepted handler stays. Without one,
    // the client keeps the last handler that the broker can have.
    const [expected, subscription] = setup.earlier
      ? ['earlier', earlier]
      : setup.outer === 'handler'
        ? ['outer', outer]
        : setup.nested === 'handler'
          ? ['nested', nested]
          : ['options', undefined];
    expect(receiver(subscription)).toEqual([expected]);
  },
);
