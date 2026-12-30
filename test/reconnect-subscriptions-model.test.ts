import { afterEach, beforeEach, expect, test, vi } from 'vitest';
import type { ByteInbound, ByteTransport } from '../src/byteTransport.js';
import { encodePacket, PacketDecoder, type BrokerPacket } from '../src/codec.js';
import { MqttError } from '../src/mqttError.js';
import { createSessionState, createTransportClient, type ByteClientOptions } from '../src/portableClient.js';
import { createReconnectingClient, type ReconnectEvent, type ReconnectOptions, type SubscriptionIntent } from '../src/reconnect.js';
import { bindSessionState, type SessionState } from '../src/sessionState.js';
import type { ReadonlyBytes, ReadonlyDeep } from '../src/util/bytes.js';
import { connectionInfo } from './experiments/durable-session.js';

// A model broker keeps at most one session and the filters that session holds. A driver walks a reconnecting client
// through sequences of connections that fail in every place this file can script. After each connected event it compares
// what the client reported with what the model session holds.

/** What happens to one connection. */
type Plan =
  | Readonly<{
      /**
       * `openFails`: the transport does not open. `connectLost`: CONNECT never reaches the broker. `connackLost`: the
       * broker processes CONNECT and its CONNACK never arrives. `connackRefused`: the broker answers 0x88.
       * `endsBeforeEvent`: every SUBACK arrives and the connection ends before the client reads the last result.
       * `birthRefused`: the factory that `create` returns publishes at QoS 1 before it resolves `connect()`, and the
       * broker refuses that PUBLISH with 0x97. `handlerEarly`: a QoS 1 PUBLISH follows the CONNACK at once, whatever the
       * session holds, and the handler rethrows the refusal of a publish it made elsewhere. `handlerMissingEarly`: the
       * same PUBLISH, and the handler rethrows the `ERR_MQTT_SESSION_MISSING` error with which the `connect()` of another
       * client rejected. `up`: nothing fails.
       */
      kind:
        | 'openFails'
        | 'connectLost'
        | 'connackLost'
        | 'connackRefused'
        | 'endsBeforeEvent'
        | 'birthRefused'
        | 'handlerEarly'
        | 'handlerMissingEarly'
        | 'up';
    }>
  | Readonly<{
      /**
       * `writeFails`: the write of the SUBSCRIBE rejects. `subscribeLost`: the SUBSCRIBE never reaches the broker.
       * `subackLost`: the broker processes the SUBSCRIBE and its SUBACK never arrives. `handlerLate`: a QoS 1 PUBLISH
       * follows the SUBACK, and the handler throws an error with the code and the flags of a refused CONNACK.
       * `handlerMissingLate`: the same PUBLISH, and the handler rethrows the `ERR_MQTT_SESSION_MISSING` error of another
       * client.
       */
      kind: 'writeFails' | 'subscribeLost' | 'subackLost' | 'handlerLate' | 'handlerMissingLate';
      /** Which SUBSCRIBE of the connection, counted from 0. */
      index: number;
    }>;

interface Step {
  readonly plan: Plan;
  /** The broker loses the session before this connection. */
  readonly lose: boolean;
  /**
   * What the application calls before this connection. `retryNow in the event` calls `retryNow()` from the `retrying`
   * event of the connection before, so this attempt starts while that one still ends.
   */
  readonly action: 'none' | 'resetSession' | 'retryNow' | 'retryNow in the event';
}

/**
 * With Clean Start false, the client does not continue a session that its state does not hold. It stops with
 * `ERR_MQTT_SESSION_MISSING`, and the scenario ends there. A state from an earlier client holds the session, and this
 * client does not know its subscriptions.
 */
type Mode =
  | 'resume'
  | 'resume with Clean Start false'
  | 'a sessionState in the factory options'
  | 'a sessionState of an earlier client in the factory options';
type Initial = 'no session' | 'a session without subscriptions' | 'a session with the subscriptions';

interface Scenario {
  readonly mode: Mode;
  readonly initial: Initial;
  readonly intents: readonly SubscriptionIntent[];
  readonly steps: readonly Step[];
  /** The step before which the application disconnects. */
  readonly disconnectAt?: number;
}

const refusedByBroker = 'denied/#';
// The broker announces that it has no shared subscriptions, so the client rejects this intent on every connection.
const rejectedByClient = '$share/readers/exact/#';
const one: readonly SubscriptionIntent[] = [{ topic: 'commands/#', qos: 1 }];
const intentSets: readonly (readonly SubscriptionIntent[])[] = [
  one,
  [
    { topic: 'commands/#', qos: 1 },
    { topic: 'alerts', qos: 1 },
  ],
  [{ topic: 'commands/#', qos: 1 }, { topic: refusedByBroker }],
  [
    { topic: 'commands/#', qos: 1 },
    { topic: rejectedByClient, qos: 1 },
  ],
  [],
];
const modes: readonly Mode[] = [
  'resume',
  'resume with Clean Start false',
  'a sessionState in the factory options',
  'a sessionState of an earlier client in the factory options',
];
const sessionMissing = 'ERR_MQTT_SESSION_MISSING';
const initials: readonly Initial[] = ['no session', 'a session without subscriptions', 'a session with the subscriptions'];

interface Connection {
  readonly plan: Plan;
  readonly end: () => void;
  /** Resolves once the factory option `onSessionEnd` has run for this connection. */
  readonly sessionEnd: PromiseWithResolvers<void>;
  /** The filters of the SUBSCRIBE packets that the broker processed. */
  readonly subscribed: string[];
  ended: boolean;
  /** Whether a connected event reported this connection. */
  connected: boolean;
  /** The Session Present flag the broker chose. Undefined when it processed no CONNECT. */
  sessionPresent: boolean | undefined;
  /** Whether CONNACK continues a session that the state does not hold. */
  stops: boolean;
  subscribeWrites: number;
}

/** A state whose session an earlier client started. */
function heldState(): SessionState {
  const { claim, state } = bindSessionState();
  const lease = claim('model');
  if (lease instanceof MqttError) throw lease;
  lease.resume(connectionInfo({ clientId: 'model' }));
  void lease.release();
  return state;
}

/** Runs one scenario and returns what the client did that the model session contradicts. */
async function violations(scenario: ReadonlyDeep<Scenario>): Promise<string[]> {
  const { intents, mode, steps } = scenario;
  const found: string[] = [];
  let session: Set<string> | undefined;
  if (scenario.initial !== 'no session') session = new Set();
  if (scenario.initial === 'a session with the subscriptions')
    for (const { topic } of intents) if (topic !== refusedByBroker && topic !== rejectedByClient) session?.add(topic);
  const connections: Connection[] = [];
  let plan: Plan = { kind: 'up' };
  /** The filters whose outcome a connected event has listed since the broker started its session. */
  const reported = new Set<string>();
  /** Whether a connected event listed the outcomes and only refused CONNACKs have followed it. */
  let knows = false;
  const resumes = mode.startsWith('resume');
  const inherits = mode === 'a sessionState of an earlier client in the factory options';
  /** Whether the session state of the client holds a session: it accepted a CONNACK, and no reset followed. */
  let holds = inherits;
  /** Whether the client stopped where the model says it has to. An event sets it while the driver waits. */
  const outcome = { halted: false };
  const halted = (): boolean => outcome.halted;

  const transport: ByteTransport = {
    name: 'Model broker',
    async open(inbound: Readonly<ByteInbound>) {
      const decoder = new PacketDecoder();
      const connection: Connection = {
        plan,
        end() {
          if (connection.ended) return;
          connection.ended = true;
          inbound.end();
        },
        sessionEnd: Promise.withResolvers<void>(),
        subscribed: [],
        ended: false,
        connected: false,
        sessionPresent: undefined,
        stops: false,
        subscribeWrites: 0,
      };
      connections.push(connection);
      const reply = (packet: ReadonlyDeep<BrokerPacket>): void => {
        queueMicrotask(() => {
          if (!connection.ended) inbound.bytes(encodePacket(packet));
        });
      };
      const { kind } = connection.plan;
      const publish = (): void => {
        reply({ cmd: 'publish', topic: 'commands/1', payload: Uint8Array.of(1), qos: 1, messageId: 1, dup: false });
      };
      if (kind === 'openFails') {
        connection.ended = true;
        throw new MqttError('ERR_MQTT_TRANSPORT', 'connect ECONNREFUSED');
      }
      return Promise.resolve({
        bufferedBytes: 0,
        async write(bytes: ReadonlyBytes) {
          for (const packet of decoder.push(bytes)) {
            if (packet.cmd === 'connect') {
              if (kind === 'connectLost') continue;
              if (kind === 'connackRefused') {
                reply({ cmd: 'connack', sessionPresent: false, reasonCode: 0x88 });
                continue;
              }
              // MQTT-3.1.2-4 to MQTT-3.1.2-6 and MQTT-3.2.2-2 to MQTT-3.2.2-3.
              connection.sessionPresent = packet.cleanStart !== true && session !== undefined;
              if (!connection.sessionPresent) {
                session = new Set();
                reported.clear();
              }
              if (kind !== 'connackLost') {
                reply({
                  cmd: 'connack',
                  sessionPresent: connection.sessionPresent,
                  reasonCode: 0,
                  sharedSubscriptionAvailable: false,
                });
                // MQTT-3.2.2-4: only a client whose state holds the session gets past this CONNACK.
                if (connection.sessionPresent && !holds) connection.stops = true;
                else holds = true;
              }
              if (kind === 'handlerEarly' || kind === 'handlerMissingEarly') publish();
            } else if (packet.cmd === 'subscribe') {
              const index = connection.subscribeWrites;
              connection.subscribeWrites += 1;
              const here = 'index' in connection.plan && connection.plan.index === index;
              if (here && kind === 'writeFails') throw new MqttError('ERR_MQTT_TRANSPORT', 'write EPIPE');
              if (here && kind === 'subscribeLost') continue;
              const granted: number[] = [];
              for (const topic of packet.topics) {
                connection.subscribed.push(topic);
                if (topic !== refusedByBroker) session?.add(topic);
                granted.push(topic === refusedByBroker ? 0x87 : (packet.qos ?? 0));
              }
              if (here && kind === 'subackLost') continue;
              reply({
                cmd: 'suback',
                messageId: packet.messageId,
                granted,
              });
              if (here && (kind === 'handlerLate' || kind === 'handlerMissingLate')) publish();
            } else if (packet.cmd === 'publish' && packet.messageId !== undefined) {
              reply({ cmd: 'puback', messageId: packet.messageId, reasonCode: kind === 'birthRefused' ? 0x97 : 0 });
            }
          }
          // The write settles one microtask after the broker read the packets.
          await Promise.resolve();
        },
        async close() {},
      });
    },
  };

  const events: ReconnectEvent[] = [];
  const reconnect: ReconnectOptions = resumes ? { resume: true } : {};
  /** How many steps have started their attempt. */
  let started = 0;
  /** What the broker and the application do before the attempt of `step`. */
  const prepare = (step: ReadonlyDeep<Step>): void => {
    if (step.lose) session = undefined;
    ({ plan } = step);
  };
  /** Compares a connected event with the model session. It runs inside the event, before anything else changes. */
  const inspect = (
    event: ReadonlyDeep<Extract<ReconnectEvent, { kind: 'connected' }>>,
    connection: ReadonlyDeep<Connection>,
  ): void => {
    const say = (what: string): void => {
      found.push(`connection ${String(connections.length)}: ${what}`);
    };
    const outcomes = event.subscriptions;
    if (connection.stops) say('a connected event for a session that the state does not hold');
    if (event.resumed !== connection.sessionPresent) say('resumed differs from the Session Present flag of the broker');
    if (outcomes.length !== 0 && outcomes.length !== intents.length) say('an outcome list that covers only some intents');
    if (knows && event.resumed && connection.subscribeWrites > 0)
      say('a SUBSCRIBE on a resume that only refused CONNACKs separate from a connected session');
    knows = true;
    for (const { topic } of intents) {
      const outcome = outcomes.find((entry) => entry.topic === topic);
      const granted = outcome !== undefined && 'result' in outcome;
      if (outcome === undefined && !reported.has(topic))
        say(`no outcome for ${topic}, and no earlier event of this session listed one`);
      reported.add(topic);
      if (topic === refusedByBroker || topic === rejectedByClient) {
        if (granted) say(`a granted outcome for ${topic}`);
        continue;
      }
      const held = session?.has(topic) === true;
      if (outcome !== undefined && !granted) say(`an error outcome for ${topic}`);
      if (granted && !held) say(`a granted outcome for ${topic}, which the session does not hold`);
      if (outcome === undefined && !held) say(`connected without ${topic} and without an outcome for it`);
      if (outcome === undefined && connection.subscribed.includes(topic)) say(`a SUBSCRIBE for ${topic} without an outcome`);
    }
  };
  const client = createReconnectingClient<ByteClientOptions>(
    (options: ReadonlyDeep<ByteClientOptions>) => {
      const attempt = connections.length;
      const inner = createTransportClient(transport, options);
      return {
        async connect() {
          const opened = await inner.connect();
          const connection = connections[attempt];
          if (connection?.plan.kind === 'birthRefused') await opened.publish('status/model', 'online', { qos: 1 });
          if (connection?.plan.kind !== 'endsBeforeEvent') return opened;
          let calls = 0;
          return {
            ...opened,
            async subscribe(topic, subscribeOptions) {
              calls += 1;
              if (calls < intents.length) return opened.subscribe(topic, subscribeOptions);
              try {
                return await opened.subscribe(topic, subscribeOptions);
              } finally {
                connection.end();
                await connection.sessionEnd.promise;
              }
            },
            async subscribeMany(topics, subscribeOptions) {
              calls += topics.length;
              if (calls < intents.length) return opened.subscribeMany(topics, subscribeOptions);
              try {
                return await opened.subscribeMany(topics, subscribeOptions);
              } finally {
                connection.end();
                await connection.sessionEnd.promise;
              }
            },
          };
        },
      };
    },
    {
      clientId: 'model',
      sessionExpiryInterval: 600,
      onMessage() {
        const kind = connections.at(-1)?.plan.kind;
        if (kind === 'handlerEarly')
          throw new MqttError('ERR_MQTT_REFUSED', 'MQTT publication refused', { reasonCode: 0x97, fatal: false });
        if (kind === 'handlerLate') throw new MqttError('ERR_MQTT_REFUSED', 'Quota exceeded elsewhere', { reasonCode: 0x97 });
        if (kind === 'handlerMissingEarly' || kind === 'handlerMissingLate')
          throw new MqttError(sessionMissing, 'MQTT broker resumed a session that the session state does not hold', {
            reasonCode: 0,
          });
      },
      onSessionEnd() {
        connections.at(-1)?.sessionEnd.resolve();
      },
      ...(mode === 'resume' ? {} : { cleanStart: false }),
      ...(resumes ? {} : { sessionState: inherits ? heldState() : createSessionState() }),
    },
    {
      // Every retry delay is 50 ms.
      random: () => 0,
      initialDelayMs: 100,
      maxDelayMs: 100,
      maxAttempts: Number.POSITIVE_INFINITY,
      subscriptions: intents,
      ...reconnect,
      onReconnect(event) {
        events.push(event);
        const connection = connections.at(-1);
        if (connection === undefined) throw new Error('An event without a connection');
        if (event.kind === 'stopped' && event.reason !== 'disconnect') {
          const code = event.error instanceof MqttError ? event.error.code : undefined;
          if (connection.stops && event.reason === 'fatal' && code === sessionMissing) outcome.halted = true;
          else found.push(`stopped with reason ${event.reason}`);
        }
        if (event.kind === 'connected') {
          connection.connected = true;
          inspect(event, connection);
        }
        if (event.kind !== 'retrying') return;
        if (connection.stops) found.push('a retry after a connection on which the client has to stop');
        if (!connection.connected && connection.plan.kind !== 'connackRefused') knows = false;
        const next = steps[started];
        if (next?.action !== 'retryNow in the event' || scenario.disconnectAt === started) return;
        // A connection whose attempt the client gave up can still be open, and it then holds the session state.
        connection.end();
        started += 1;
        prepare(next);
        if (!client.retryNow()) found.push('retryNow() returned false inside the retrying event');
      },
    },
  );

  let disconnected = false;
  for (const [index, step] of steps.entries()) {
    if (halted()) break;
    if (scenario.disconnectAt === index) {
      await client.disconnect();
      disconnected = true;
      break;
    }
    const last = connections.at(-1);
    if (index < started) {
      // The retrying event of an earlier connection has started this attempt.
    } else if (step.action === 'retryNow in the event') {
      // The connection before this one is connected. Its end reports the retrying event that starts this attempt.
      last?.end();
      await vi.advanceTimersByTimeAsync(0);
    } else {
      prepare(step);
      if (step.action === 'resetSession') {
        client.resetSession();
        // Without `resume` the client has no state of its own to reset.
        if (resumes) holds = false;
      }
      if (last !== undefined && !last.ended) {
        last.end();
        await vi.advanceTimersByTimeAsync(0);
      }
      started = index + 1;
      if (last === undefined) await vi.advanceTimersByTimeAsync(0);
      else if (step.action === 'retryNow') {
        if (!client.retryNow()) found.push(`step ${String(index)}: retryNow() returned false while the client waited`);
        await vi.advanceTimersByTimeAsync(0);
      } else await vi.advanceTimersByTimeAsync(50);
    }
    // A connection whose plan withholds an answer stays open until the driver ends it.
    const current = connections.at(-1);
    if (current !== undefined && !current.ended && !current.connected) {
      current.end();
      await vi.advanceTimersByTimeAsync(0);
    }
    if (!halted() && (started <= index || connections.length !== started))
      found.push(`step ${String(index)}: ${String(started)} attempts started and ${String(connections.length)} connections opened`);
  }
  if (!disconnected) await client.disconnect();
  const total = events.length;
  await vi.advanceTimersByTimeAsync(1000);
  if (events.length !== total) found.push('an event after disconnect()');
  const final = events.at(-1);
  let stops = false;
  for (const connection of connections) stops ||= connection.stops;
  if (stops && !halted()) found.push('no stop on a connection on which the client has to stop');
  const last = halted() ? 'fatal' : 'disconnect';
  if (final?.kind !== 'stopped' || final.reason !== last) found.push(`no stopped event with reason ${last} at the end`);
  return found;
}

function describe(scenario: ReadonlyDeep<Scenario>): string {
  const steps = scenario.steps.map(({ plan, lose, action }) =>
    [lose ? 'lose the session' : '', action === 'none' ? '' : action, plan.kind, 'index' in plan ? String(plan.index) : '']
      .filter((part) => part !== '')
      .join(' '),
  );
  const filters = scenario.intents.map(({ topic }) => topic).join(',');
  const stop = scenario.disconnectAt === undefined ? '' : `, disconnect before step ${String(scenario.disconnectAt)}`;
  return `${scenario.mode}, ${scenario.initial}, intents [${filters}]: ${steps.join(' -> ')}${stop}`;
}

/**
 * The plans for a connection that makes `count` subscriptions. `lost` adds the two in which a packet of the client never
 * reaches the broker. The client sees them as it sees a lost CONNACK or SUBACK, and the broker as an open that failed.
 */
function plans(count: number, lost: boolean): Plan[] {
  const list: Plan[] = [
    { kind: 'openFails' },
    { kind: 'connackLost' },
    { kind: 'connackRefused' },
    { kind: 'endsBeforeEvent' },
    { kind: 'up' },
  ];
  if (lost) list.push({ kind: 'connectLost' });
  for (let index = 0; index < count; index += 1) {
    list.push({ kind: 'writeFails', index }, { kind: 'subackLost', index });
    if (lost) list.push({ kind: 'subscribeLost', index });
  }
  return list;
}

/** The plans in which an attempt ends with `ERR_MQTT_REFUSED`, and the lost CONNACK that a wrong reading of them exposes. */
const refusals: readonly Plan[] = [
  { kind: 'connackRefused' },
  { kind: 'connackLost' },
  { kind: 'birthRefused' },
  { kind: 'handlerEarly' },
  { kind: 'handlerLate', index: 0 },
];

/** The plans in which a handler lets the `ERR_MQTT_SESSION_MISSING` error of another client escape. */
const foreignErrors: readonly Plan[] = [{ kind: 'handlerMissingEarly' }, { kind: 'handlerMissingLate', index: 0 }];

function* sequences(alphabet: readonly Step[], length: number): Generator<Step[]> {
  if (length === 0) {
    yield [];
    return;
  }
  for (const head of alphabet) for (const tail of sequences(alphabet, length - 1)) yield [head, ...tail];
}

beforeEach(() => {
  vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval', 'performance'] });
});

afterEach(() => {
  vi.useRealTimers();
});

test.each(modes)(
  'after every sequence of up to three connections the session holds what a connected event implies, with %s',
  async (mode) => {
    const alphabet: Step[] = [];
    for (const plan of plans(one.length, false)) for (const lose of [false, true]) alphabet.push({ plan, lose, action: 'none' });
    const failed: string[] = [];
    let count = 0;
    for (const initial of initials) {
      for (let length = 0; length <= 2; length += 1) {
        for (const prefix of sequences(alphabet, length)) {
          for (const lose of [false, true]) {
            const scenario: Scenario = {
              mode,
              initial,
              intents: one,
              steps: [...prefix, { plan: { kind: 'up' }, lose, action: 'none' }],
            };
            const found = await violations(scenario);
            count += 1;
            if (found.length > 0) failed.push(`${describe(scenario)} => ${found.join('; ')}`);
          }
        }
      }
    }
    expect(failed.slice(0, 5)).toEqual([]);
    // 14 steps for a connection, so 1 + 14 + 196 prefixes, 3 broker states and 2 last steps.
    expect(count).toBe(1266);
  },
  120_000,
);

test.each(modes)(
  'only a refused CONNACK keeps what the client knew, in every order of two refusals after a connected session, with %s',
  async (mode) => {
    const inEvent: readonly Step['action'][] = ['none', 'retryNow in the event'];
    const alphabet: Step[] = [];
    for (const plan of refusals)
      for (const lose of [false, true]) for (const action of inEvent) alphabet.push({ plan, lose, action });
    const up: Step = { plan: { kind: 'up' }, lose: false, action: 'none' };
    const failed: string[] = [];
    let count = 0;
    for (let length = 0; length <= 2; length += 1) {
      for (const middle of sequences(alphabet, length)) {
        const scenario: Scenario = { mode, initial: 'no session', intents: one, steps: [up, ...middle, up] };
        const found = await violations(scenario);
        count += 1;
        if (found.length > 0) failed.push(`${describe(scenario)} => ${found.join('; ')}`);
      }
    }
    expect(failed.slice(0, 5)).toEqual([]);
    // 20 steps for a connection, so 1 + 20 + 400 sequences between the two connected sessions.
    expect(count).toBe(421);
  },
  120_000,
);

test.each(modes)(
  'an ERR_MQTT_SESSION_MISSING error from a handler retries at every place in three connections, with %s',
  async (mode) => {
    // The client must not take that error for the answer to its own CONNECT. It would start a new session and discard
    // the one it holds.
    const alphabet: Step[] = [];
    for (const plan of [{ kind: 'up' }, { kind: 'connackLost' }, { kind: 'connackRefused' }, ...foreignErrors] as const)
      for (const action of ['none', 'retryNow in the event'] as const) alphabet.push({ plan, lose: false, action });
    const failed: string[] = [];
    let count = 0;
    for (const initial of initials) {
      for (let length = 1; length <= 3; length += 1) {
        for (const steps of sequences(alphabet, length)) {
          // The first step has no retrying event that could start it.
          if (steps[0]?.action !== 'none') continue;
          const scenario: Scenario = { mode, initial, intents: one, steps };
          const found = await violations(scenario);
          count += 1;
          if (found.length > 0) failed.push(`${describe(scenario)} => ${found.join('; ')}`);
        }
      }
    }
    expect(failed.slice(0, 5)).toEqual([]);
    // 10 steps for a connection and 5 for the first, so 5 + 50 + 500 sequences for each of 3 broker states.
    expect(count).toBe(1665);
  },
  120_000,
);

test('after seeded random sequences of up to ten connections the session holds what a connected event implies', async () => {
  // The Lehmer generator of Park and Miller, so a failure names a sequence that every run draws again.
  let state = 20_261_128;
  const random = (): number => {
    state = (state * 48_271) % 2_147_483_647;
    return state / 2_147_483_647;
  };
  const pick = <Item>(list: readonly Item[]): Item => {
    const item = list[Math.floor(random() * list.length)];
    if (item === undefined) throw new Error('Cannot pick from an empty list');
    return item;
  };
  const failed: string[] = [];
  for (let sample = 0; sample < 1000; sample += 1) {
    const intents = pick(intentSets);
    const length = 1 + Math.floor(random() * 10);
    const steps: Step[] = [];
    for (let index = 0; index < length; index += 1) {
      // The first step has no wait that retryNow() could end.
      const action = pick<Step['action']>(
        index === 0
          ? ['none', 'none', 'resetSession']
          : ['none', 'none', 'none', 'resetSession', 'retryNow', 'retryNow in the event'],
      );
      const plan: Plan =
        random() < 0.4 ? { kind: 'up' } : pick([...plans(Math.max(1, intents.length), true), ...refusals, ...foreignErrors]);
      steps.push({ plan, lose: random() < 0.25, action });
    }
    const scenario: Scenario = {
      mode: pick(modes),
      initial: pick(initials),
      intents,
      steps,
      ...(random() < 0.2 ? { disconnectAt: Math.floor(random() * length) } : {}),
    };
    const found = await violations(scenario);
    if (found.length > 0) failed.push(`${describe(scenario)} => ${found.join('; ')}`);
  }
  expect(failed.slice(0, 5)).toEqual([]);
}, 120_000);
