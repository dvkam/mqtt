import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import { createSessionState, createTransportClient, type ClientSession, type SessionEnd } from '../src/portableClient.js';
import { exchangeBroker, settle } from './experiments/exchange-broker.js';

// A seeded random walk of a conforming broker that fills the client's Receive Maximum with QoS 1 and QoS 2 publications.
// The broker reuses each Packet Identifier as soon as its exchange ended. After a resume it sends its unfinished
// PUBLISH and PUBREL packets again in the order of the messages, or it says that it lost the session and forgets them.
// A resumed connection can have a smaller Receive Maximum, and the broker then holds back what exceeds it. A PUBREL can
// follow its PUBREC later, together with others.
// A client without a QoS 2 handler refuses each QoS 2 publication, which ends its exchange at the PUBREC.
// Handlers return at once or settle at a random later step, writes stay pending for a while, and connections drop and
// disconnect at random steps.

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'performance'] });
});

afterEach(() => {
  vi.useRealTimers();
});

/** Mulberry32, so a seed names one walk. */
function random(seed: number): () => number {
  let state = seed >>> 0;
  return () => {
    state = (state + 0x6d2b79f5) >>> 0;
    let mixed = state;
    mixed = Math.imul(mixed ^ (mixed >>> 15), mixed | 1);
    mixed ^= mixed + Math.imul(mixed ^ (mixed >>> 7), mixed | 61);
    return ((mixed ^ (mixed >>> 14)) >>> 0) / 4_294_967_296;
  };
}

interface Call {
  readonly message: number;
  readonly connection: number;
  state: 'pending' | 'fulfilled' | 'rejected';
  readonly resolve: () => void;
  readonly reject: (error: Readonly<Error>) => void;
}

/** A message whose exchange the broker has not finished, and the packet it waits for. */
interface Exchange {
  readonly message: number;
  readonly qos: 1 | 2;
  readonly messageId: number;
  awaits: 'puback' | 'pubrec' | 'pubcomp';
  /** Whether a resumed session sent the PUBREL again, so that the client may have forgotten the exchange. */
  repeated: boolean;
}

interface Outcome {
  readonly violations: readonly string[];
  readonly trace: readonly string[];
  readonly completed: number;
  /** The most publications that waited for an answer on one connection. */
  readonly widest: number;
  /** The PUBCOMP packets with reason 0x92, for a PUBREL whose first PUBCOMP was lost. */
  readonly forgotten: number;
  /** The PUBREC packets with reason 0x83. */
  readonly refusals: number;
  /** The connections after the first. */
  readonly resumed: number;
}

async function walk(
  seed: number,
  steps: number,
  receiveMaximum: number,
  losesSession: boolean,
  refuses: boolean,
): Promise<Outcome> {
  const next = random(seed);
  const trace: string[] = [];
  const violations: string[] = [];
  const calls: Call[] = [];
  const ends: SessionEnd[] = [];
  const sessionState = createSessionState();
  let sessionPresent = false;
  let holdRate = 0.2;
  const peer = exchangeBroker({
    connack: () => ({ sessionPresent }),
    hold: ({ cmd }) => (cmd === 'puback' || cmd === 'pubrec' || cmd === 'pubcomp') && next() < holdRate,
  });
  let connection = -1;
  let session: ClientSession | undefined;
  let seenEnds = 0;
  let cursor = 0;
  let nextMessage = 1;
  let lastFirstCall = 0;
  let widest = 0;
  let completed = 0;
  // In the order of the messages. The publications of this connection that the client has to acknowledge, in the order
  // the broker sent them, are `unanswered`.
  let open: Exchange[] = [];
  let unanswered: Readonly<Exchange>[] = [];
  // The PUBLISH packets of this connection without a PUBACK or PUBCOMP, which MQTT-3.3.4-9 limits to `limit`.
  const counted = new Set<Readonly<Exchange>>();
  let limit = receiveMaximum;
  // What a smaller window holds back after a resume, and the exchanges whose PUBREL is due.
  let resends: Exchange[] = [];
  let owed: Exchange[] = [];
  let forgotten = 0;
  let refusals = 0;
  const has = (message: number, ...states: readonly Call['state'][]): boolean =>
    calls.some((call: Readonly<Call>) => call.message === message && states.includes(call.state));

  const handler = async (topic: string, qos: 1 | 2): Promise<void> => {
    const message = Number(topic.slice(1));
    const mine = connection;
    trace.push(`c${String(mine)} handler ${topic}`);
    if (calls.some((call: Readonly<Call>) => call.connection === mine && call.state === 'pending'))
      violations.push(`the handler for ${topic} started while another one of the same connection ran`);
    if (qos === 2 && has(message, 'pending', 'fulfilled'))
      violations.push(`a second handler call for ${topic} while an earlier call is pending or fulfilled`);
    if (!has(message, 'pending', 'fulfilled', 'rejected')) {
      if (message < lastFirstCall) violations.push(`${topic} reached its handler after m${String(lastFirstCall)}`);
      lastFirstCall = message;
    }
    if (next() < 0.5) {
      calls.push({ message, connection: mine, state: 'fulfilled', resolve() {}, reject() {} });
      return;
    }
    await new Promise<void>((resolve, reject) => {
      calls.push({ message, connection: mine, state: 'pending', resolve, reject });
    });
  };

  const send = (exchange: Readonly<Exchange>, dup: boolean): void => {
    const { message, messageId, qos } = exchange;
    const topic = 'm' + String(message);
    trace.push(`broker PUBLISH ${topic} qos ${String(qos)} id ${String(messageId)}${dup ? ' dup' : ''}`);
    counted.add(exchange);
    unanswered.push(exchange);
    peer.connection(connection).deliver({ cmd: 'publish', topic, payload: 'x', qos, messageId, dup });
  };

  const release = ({ messageId }: Readonly<Exchange>): void => {
    trace.push(`broker PUBREL ${String(messageId)}`);
    peer.connection(connection).deliver({ cmd: 'pubrel', messageId, reasonCode: 0 });
  };

  const live = (): boolean => ends.length === seenEnds;

  /** Send the PUBREL packets that are due, in the order of their PUBRECs. */
  const releaseOwed = (): void => {
    for (const exchange of owed.splice(0)) if (live()) release(exchange);
  };

  /** Send again what the window held back. */
  const resend = (): void => {
    while (live() && counted.size < limit) {
      const exchange = resends.shift();
      if (exchange === undefined) return;
      send(exchange, true);
    }
  };

  /** Fill the window with new messages. */
  const publish = (): void => {
    resend();
    while (live() && resends.length === 0 && counted.size < limit && next() < 0.9) {
      let messageId = 1;
      while (open.some((exchange: Readonly<Exchange>) => exchange.messageId === messageId)) messageId += 1;
      const qos = next() < 0.5 ? 1 : 2;
      const exchange: Exchange = {
        message: nextMessage++,
        qos,
        messageId,
        awaits: qos === 1 ? 'puback' : 'pubrec',
        repeated: false,
      };
      open.push(exchange);
      send(exchange, false);
    }
    widest = Math.max(widest, unanswered.length);
  };

  /** Read what the client wrote, and answer as the broker. */
  const read = async (): Promise<void> => {
    await settle();
    const { packets } = peer.connection(connection);
    while (live() && cursor < packets.length) {
      const packet = packets[cursor++];
      if (packet?.cmd === 'disconnect') {
        trace.push(`client DISCONNECT ${String(packet.reasonCode ?? 0)}`);
        if ((packet.reasonCode ?? 0) >= 0x80) violations.push('the client sent an error DISCONNECT to a conforming broker');
      }
      if (packet?.cmd !== 'puback' && packet?.cmd !== 'pubrec' && packet?.cmd !== 'pubcomp') continue;
      trace.push(`client ${packet.cmd} ${String(packet.messageId)}`);
      const exchange = open.find(({ messageId }: Readonly<Exchange>) => messageId === packet.messageId);
      if (exchange?.awaits !== packet.cmd) {
        violations.push(`${packet.cmd} ${String(packet.messageId)} answers nothing`);
        continue;
      }
      const refused = refuses && packet.cmd === 'pubrec';
      if (refused) {
        if (packet.reasonCode === 0x83) refusals += 1;
        else violations.push(`pubrec with reason ${String(packet.reasonCode)} instead of a refusal`);
      } else if (packet.reasonCode === 0x92 && exchange.repeated && packet.cmd === 'pubcomp') forgotten += 1;
      else if (packet.reasonCode !== 0) violations.push(`${packet.cmd} with reason ${String(packet.reasonCode)}`);
      if (packet.cmd !== 'pubcomp') {
        // MQTT-4.6.0-2 and MQTT-4.6.0-3 order the PUBACKs and the PUBRECs. One handler at a time orders both together.
        if (unanswered[0] !== exchange) violations.push(`${packet.cmd} ${String(packet.messageId)} left out of order`);
        unanswered = unanswered.filter((other: Readonly<Exchange>) => other !== exchange);
        if (!refused && !has(exchange.message, 'fulfilled'))
          violations.push(`${packet.cmd} for m${String(exchange.message)} unhandled`);
      }
      if (packet.cmd === 'pubrec' && !refused) {
        exchange.awaits = 'pubcomp';
        owed.push(exchange);
        if (next() < 0.6) releaseOwed();
      } else {
        completed += 1;
        counted.delete(exchange);
        open = open.filter((other: Readonly<Exchange>) => other !== exchange);
      }
      await settle();
    }
  };

  const connect = async (cleanStart: boolean): Promise<void> => {
    seenEnds = ends.length;
    connection += 1;
    cursor = 0;
    session = await createTransportClient(peer.transport, {
      clientId: 'fuzz',
      cleanStart,
      receiveMaximum: limit,
      sessionExpiryInterval: 60,
      sessionState,
      onQosOneMessage: async ({ topic }: Readonly<{ topic: string }>) => handler(topic, 1),
      ...(refuses ? {} : { onQosTwoMessage: async ({ topic }: Readonly<{ topic: string }>) => handler(topic, 2) }),
      onSessionEnd(event) {
        ends.push(event);
      },
    }).connect();
    trace.push(`c${String(connection)} connected, Session Present ${String(sessionPresent)}`);
    if (peer.connection(connection).packets[0]?.cmd === 'connect') cursor = 1;
    counted.clear();
    unanswered = [];
    owed = [];
    resends = open.filter(({ awaits }: Readonly<Exchange>) => awaits !== 'pubcomp');
    for (const exchange of open) {
      if (exchange.awaits !== 'pubcomp') continue;
      exchange.repeated = true;
      release(exchange);
    }
    resend();
  };

  const reconnect = async (): Promise<void> => {
    await settle();
    sessionPresent = !losesSession || next() < 0.7;
    if (!sessionPresent) open = [];
    limit = next() < 0.5 ? receiveMaximum : 1 + Math.floor(next() * receiveMaximum);
    await connect(false);
  };

  /** Settle the call with this index in `calls`. */
  const settleCall = (index: number, fulfills: boolean): void => {
    const call = calls[index];
    if (call === undefined) return;
    trace.push(`the handler of m${String(call.message)} on c${String(call.connection)} ${fulfills ? 'fulfills' : 'fails'}`);
    call.state = fulfills ? 'fulfilled' : 'rejected';
    if (fulfills) call.resolve();
    else call.reject(new Error('handler failed'));
  };

  await connect(true);
  for (let step = 0; step < steps; step++) {
    publish();
    await read();
    if (!live()) {
      await reconnect();
      continue;
    }
    const pending = calls.flatMap((call: Readonly<Call>, index) => (call.state === 'pending' ? [index] : []));
    const chosen = pending[Math.floor(next() * pending.length)];
    const choice = next();
    if (choice < 0.6 && chosen !== undefined) settleCall(chosen, next() < 0.9);
    else if (choice < 0.7) peer.releaseWrites();
    else if (choice < 0.8) releaseOwed();
    else if (choice < 0.86) {
      // The connection can take an acknowledgment with it that the broker never read.
      if (chosen !== undefined && next() < 0.5) {
        settleCall(chosen, true);
        await settle();
      }
      if (next() < 0.5) {
        releaseOwed();
        await settle();
      }
      trace.push(`c${String(connection)} drops`);
      peer.connection(connection).end();
      await reconnect();
    } else if (choice < 0.88) {
      trace.push(`c${String(connection)} disconnect()`);
      const closed = session?.disconnect().catch(() => {});
      peer.releaseWrites();
      await closed;
      await reconnect();
    }
  }

  // Once nothing fails any more, every open exchange has to finish.
  holdRate = 0;
  for (let round = 0; round < 40 * (receiveMaximum + 1) && open.length > 0; round++) {
    if (!live()) await reconnect();
    peer.releaseWrites();
    releaseOwed();
    resend();
    for (const [index, call] of calls.entries()) if (call.state === 'pending') settleCall(index, true);
    await read();
  }
  if (open.length > 0) violations.push(`${String(open.length)} exchanges never finished`);
  for (const end of ends)
    if (end.kind === 'error' && !/handler failed|closed|ended/iv.test(end.error.message))
      violations.push(`a session ended with ${end.error.message}`);
  await session?.disconnect().catch(() => {});
  return { violations, trace, completed, widest, forgotten, refusals, resumed: connection };
}

test.each([
  [1, false, false],
  [2, false, false],
  [3, true, false],
  [8, false, false],
  [8, true, false],
  [40, true, false],
  [1, false, true],
  [8, true, true],
] as const)(
  'a client with Receive Maximum %i delivers in order and finishes every exchange, broker loses sessions: %s, client refuses QoS 2: %s',
  async (receiveMaximum, losesSession, refuses) => {
    const outcomes: Outcome[] = [];
    for (let seed = 1; seed <= 150; seed++)
      outcomes.push(await walk(seed * 7919 + receiveMaximum, 80, receiveMaximum, losesSession, refuses));
    expect(
      outcomes
        .filter((outcome: Readonly<Outcome>) => outcome.violations.length > 0)
        .map((outcome: Readonly<Outcome>) => [...outcome.violations, ...outcome.trace]),
    ).toEqual([]);
    const total = (count: (outcome: Readonly<Outcome>) => number): number =>
      outcomes.reduce((sum: number, outcome: Readonly<Outcome>) => sum + count(outcome), 0);
    // The walks finish exchanges, resume sessions, lose a PUBCOMP and fill the window.
    // A refusal leaves no PUBCOMP to lose.
    expect(total((outcome: Readonly<Outcome>) => (refuses ? outcome.refusals : outcome.forgotten))).toBeGreaterThan(
      refuses ? 1000 : 10,
    );
    expect(total((outcome: Readonly<Outcome>) => outcome.completed)).toBeGreaterThan(1000);
    expect(total((outcome: Readonly<Outcome>) => outcome.resumed)).toBeGreaterThan(500);
    expect(Math.max(...outcomes.map((outcome: Readonly<Outcome>) => outcome.widest))).toBe(receiveMaximum);
  },
);
