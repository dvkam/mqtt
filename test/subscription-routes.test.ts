import { describe, expect, test, vi } from 'vitest';
import { portablePlatform } from '../src/portablePlatform.js';
import type { MessageHandler, ReceivedMessage } from '../src/session.js';
import { filterIdentifier, StoredRoutes, type FilterTarget } from '../src/storedRoutes.js';
import { deliverTo, matchesTopic, routeTarget, SubscriptionRoutes, type RouteTarget } from '../src/subscriptionRoutes.js';

// MQTT 5 section 4.7. The examples of the specification come first.
test.each([
  ['sport/tennis/player1/#', 'sport/tennis/player1', true],
  ['sport/tennis/player1/#', 'sport/tennis/player1/ranking', true],
  ['sport/tennis/player1/#', 'sport/tennis/player1/score/wimbledon', true],
  ['sport/#', 'sport', true],
  ['#', 'sport/tennis', true],
  ['sport/tennis/+', 'sport/tennis/player1', true],
  ['sport/tennis/+', 'sport/tennis/player1/ranking', false],
  ['sport/+', 'sport', false],
  ['sport/+', 'sport/', true],
  ['+', 'finance', true],
  ['+/tennis/#', 'sport/tennis', true],
  ['+/+', '/finance', true],
  ['/+', '/finance', true],
  ['+', '/finance', false],
  ['#', '$SYS/monitor/Clients', false],
  ['+/monitor/Clients', '$SYS/monitor/Clients', false],
  ['$SYS/#', '$SYS/monitor/Clients', true],
  ['$SYS/monitor/+', '$SYS/monitor/Clients', true],
  ['ACCOUNTS', 'Accounts', false],
  ['/finance', 'finance', false],
  ['a/b', 'a/b', true],
  ['a/b', 'a/b/c', false],
  ['a/b/c', 'a/b', false],
  ['a/#', 'ab', false],
  ['a/#', 'a/', true],
  ['a/b/#', 'a', false],
  ['a/+/#', 'a/b', true],
  ['a/+/#', 'a', false],
  ['a//b', 'a//b', true],
  ['a/+/b', 'a//b', true],
  ['+/+/+', '//', true],
  ['+/+', '//', false],
  ['#', '/', true],
  ['a/+/c', 'a/$SYS/c', true],
  ['+/a', 'x/$a', false],
  ['é/+', 'é/😀', true],
])('%s matches %s: %s', (filter, topic, expected) => {
  expect(matchesTopic(filter, topic)).toBe(expected);
});

/** The matching rules written level by level. */
function reference(filter: string, topic: string): boolean {
  const filters = filter.split('/');
  const levels = topic.split('/');
  if (topic.startsWith('$') && (filters[0] === '+' || filters[0] === '#')) return false;
  for (const [index, level] of filters.entries()) {
    if (level === '#') return true;
    if (index >= levels.length || (level !== '+' && level !== levels[index])) return false;
  }
  return filters.length === levels.length;
}

test('agrees with a matcher that compares level by level for every short filter and topic', () => {
  const texts = (parts: readonly string[], most: number): string[] => {
    let all = [...parts];
    let last = all;
    for (let size = 2; size <= most; size++) {
      last = last.flatMap((head) => parts.map((part) => head + '/' + part));
      all = [...all, ...last];
    }
    return all;
  };
  const topics = texts(['', 'a', 'ab', '$a'], 4).filter((topic) => topic !== '');
  const prefixes = texts(['', 'a', 'ab', '$a', '+'], 3);
  const filters = ['#', ...prefixes.filter((filter) => filter !== ''), ...prefixes.map((filter) => filter + '/#')];
  const wrong: string[] = [];
  for (const filter of filters)
    for (const topic of topics) if (matchesTopic(filter, topic) !== reference(filter, topic)) wrong.push(filter + ' and ' + topic);
  expect(wrong).toEqual([]);
});

function target(name: unknown): RouteTarget {
  return { handler: name, deliver() {} };
}

/** The handlers a message with `identifiers` for `topic` goes to. */
function handlers(
  routes: Readonly<Pick<SubscriptionRoutes, 'match'>>,
  topic: string,
  ...identifiers: readonly number[]
): unknown[] {
  const found = routes.match({ topic, ...(identifiers.length === 0 ? {} : { subscriptionIdentifiers: identifiers }) }, true, true);
  return (found ?? []).map(({ handler }: Readonly<{ handler: unknown }>) => handler);
}

describe('the routes of a session', () => {
  test('a message with identifiers goes once to each of their handlers whose filter matches', () => {
    const routes = new SubscriptionRoutes();
    const first = routes.subscribe('a/#', target('first'), true);
    const second = routes.subscribe('a/+', target('second'), true);
    first.settle(true);
    second.settle(true);
    expect([first.identifier, second.identifier]).toEqual([1, 2]);
    expect(handlers(routes, 'a/b', 1)).toEqual(['first']);
    expect(handlers(routes, 'a/b', 2, 1, 2)).toEqual(['second', 'first']);
    expect(handlers(routes, 'a/b/c', 1, 2)).toEqual(['first']);
    expect(handlers(routes, 'a/b', 3)).toEqual([]);
  });

  test('a message without identifiers goes to every handler whose filter matches', () => {
    const routes = new SubscriptionRoutes();
    routes.subscribe('a/#', target('first'), false).settle(true);
    routes.subscribe('$share/group/a/+', target('shared'), false).settle(true);
    routes.subscribe('$share/group/+/x', target('system'), false).settle(true);
    expect(handlers(routes, 'a/b')).toEqual(['first', 'shared']);
    expect(handlers(routes, '$SYS/x')).toEqual([]);
  });

  test('a message without an identifier belongs to a subscription without one', () => {
    const routes = new SubscriptionRoutes();
    routes.subscribe('a/#', target('first'), true).settle(true);
    // Only a broker that ignores identifiers can send this one.
    expect(handlers(routes, 'a/b')).toEqual(['first']);
    routes.subscribe('a/b', undefined, true).settle(true);
    expect(handlers(routes, 'a/b')).toEqual([]);
    expect(handlers(routes, 'a/b', 1)).toEqual(['first']);
  });

  test('a new handler takes over at the SUBACK with the same identifier, and a refusal keeps the old one', () => {
    const routes = new SubscriptionRoutes();
    routes.subscribe('a', target('old'), true).settle(true);
    const refused = routes.subscribe('a', target('refused'), true);
    expect(refused.identifier).toBe(1);
    expect(handlers(routes, 'a', 1)).toEqual(['old']);
    refused.settle(false);
    expect(handlers(routes, 'a', 1)).toEqual(['old']);
    routes.subscribe('a', target('new'), true).settle(true);
    expect(handlers(routes, 'a', 1)).toEqual(['new']);
  });

  test('a new filter keeps its handler when the connection ends before the SUBACK', () => {
    const routes = new SubscriptionRoutes();
    const first = routes.subscribe('a', target('first'), true);
    const second = routes.subscribe('a', target('second'), true);
    first.sent();
    second.sent();
    for (const change of [first, second]) change.settle(undefined);
    expect(handlers(routes, 'a', 1)).toEqual(['second']);
    // An unanswered command changes nothing once the broker accepted a handler.
    routes.subscribe('a', target('accepted'), true).settle(true);
    routes.subscribe('a', target('unanswered'), true).settle(undefined);
    routes.unsubscribe('a').settle(undefined);
    expect(handlers(routes, 'a', 1)).toEqual(['accepted']);
    routes.unsubscribe('a').settle(true);
    expect(routes.empty).toBe(true);
  });

  test('without identifiers a new filter gets early messages and a replacement waits for its SUBACK', () => {
    const routes = new SubscriptionRoutes();
    const first = routes.subscribe('a', target('old'), false);
    expect(handlers(routes, 'a')).toEqual([]);
    first.sent();
    expect(handlers(routes, 'a')).toEqual(['old']);
    first.settle(true);
    const second = routes.subscribe('a', target('new'), false);
    second.sent();
    expect(handlers(routes, 'a')).toEqual(['old']);
    second.settle(true);
    expect(handlers(routes, 'a')).toEqual(['new']);
  });

  test('a filter keeps its identifier until its subscription ended', () => {
    const routes = new SubscriptionRoutes();
    routes.subscribe('a', target('same'), true).settle(true);
    const removed = routes.unsubscribe('a');
    const added = routes.subscribe('a', target('same'), true);
    expect(added.identifier).toBe(1);
    removed.settle(true);
    added.settle(true);
    expect(handlers(routes, 'a', 1)).toEqual(['same']);
    expect(routes.subscribe('a', target('same'), false).identifier).toBe(0);
    routes.unsubscribe('a').settle(true);
    expect(handlers(routes, 'a', 1)).toEqual([]);
  });

  test('the last command for a filter decides, whatever the order of the answers', () => {
    const steps = ['first', 'second', undefined, 'third'] as const;
    const orders = (left: readonly number[]): number[][] =>
      left.length === 0
        ? [[]]
        : left.flatMap((next) => orders(left.filter((step) => step !== next)).map((rest: readonly number[]) => [next, ...rest]));
    for (const refused of [undefined, 0, 1, 2, 3])
      for (const order of orders([0, 1, 2, 3])) {
        const routes = new SubscriptionRoutes();
        routes.subscribe('a', target('zero'), true).settle(true);
        const changes = steps.map((step) =>
          step === undefined ? routes.unsubscribe('a') : routes.subscribe('a', target(step), true),
        );
        for (const change of changes) change.sent();
        let latest = -1;
        for (const step of order) {
          changes[step]?.settle(step !== refused);
          if (step !== refused) latest = Math.max(latest, step);
          // The broker handled the commands before an accepted one, so none of their handlers gets another message.
          const reachable = handlers(routes, 'a', 1, 2, 3, 4);
          for (const earlier of ['zero', ...steps].slice(0, latest + 1)) expect(reachable).not.toContain(earlier ?? 'unsubscribed');
        }
        // Without the third subscription, the unsubscribe before it is the last accepted command.
        expect(handlers(routes, 'a', 1, 2, 3, 4)).toEqual(refused === 3 ? [] : ['third']);
        expect(routes.empty).toBe(refused === 3);
      }
  });

  test('a command settles once, and an unsubscribe for an unknown filter changes nothing', () => {
    const routes = new SubscriptionRoutes();
    routes.unsubscribe('a').settle(true);
    expect(routes.empty).toBe(true);
    const change = routes.subscribe('a', target('only'), true);
    change.settle(true);
    change.settle(false);
    expect(handlers(routes, 'a', 1)).toEqual(['only']);
  });

  test('a command takes its place when the client writes it, and one that was never written changes nothing', () => {
    const routes = new SubscriptionRoutes();
    const first = routes.subscribe('a', target('called first'), true);
    const second = routes.subscribe('a', target('called second'), true);
    const plain = routes.subscribe('a', undefined, true);
    second.sent();
    first.sent();
    expect(handlers(routes, 'a', 1)).toEqual(['called second']);
    first.settle(true);
    second.settle(true);
    expect(handlers(routes, 'a', 1)).toEqual(['called first']);
    plain.settle(false);
    plain.sent();
    expect(handlers(routes, 'a', 1)).toEqual(['called first']);
  });

  test('a filter stays known while a SUBSCRIBE with a handler waits for its write', () => {
    const routes = new SubscriptionRoutes();
    const waiting = routes.subscribe('a', target('waiting'), true);
    const removed = routes.unsubscribe('a');
    removed.sent();
    removed.settle(true);
    expect(routes.empty).toBe(false);
    waiting.sent();
    waiting.settle(true);
    expect(handlers(routes, 'a', waiting.identifier)).toEqual(['waiting']);
    routes.unsubscribe('a').settle(true);
    const refused = routes.subscribe('a', target('refused'), true);
    refused.settle(false);
    expect(routes.empty).toBe(true);
  });

  test('a subscription without a handler replaces the one with a handler', () => {
    const routes = new SubscriptionRoutes();
    routes.subscribe('a', target('old'), true).settle(true);
    const plain = routes.subscribe('a', undefined, true);
    expect(plain.identifier).toBe(0);
    plain.settle(true);
    expect(routes.empty).toBe(true);
    expect(handlers(routes, 'a', 1)).toEqual([]);
  });

  test('a cleared session has no handlers, and an answer of the old session changes nothing', () => {
    const routes = new SubscriptionRoutes();
    routes.subscribe('a', target('old'), true).settle(true);
    const pending = routes.subscribe('a', target('pending'), true);
    routes.clear();
    pending.settle(true);
    expect(routes.empty).toBe(true);
    // The identifier is new, because the broker can still hold messages for the old ones.
    expect(routes.subscribe('a', target('next'), true).identifier).toBe(2);
  });

  test('a restored session finds its handlers by the same identifiers in any order', () => {
    const before = new StoredRoutes();
    const [wide, narrow] = ['a/#', 'a/+'].map((filter) => before.subscribe(filter, target(filter), true).identifier);
    const after = new StoredRoutes();
    after.adopt([
      ['a/+', target('narrow')],
      ['a/#', target('wide')],
    ]);
    expect(handlers(after, 'a/b', wide ?? 0)).toEqual(['wide']);
    expect(handlers(after, 'a/b', narrow ?? 0)).toEqual(['narrow']);
  });

  test('a message without an identifier in a restored session goes to the client, or by topic when that has no handler', () => {
    const routes = new StoredRoutes();
    routes.adopt([['a', target('restored')]]);
    expect(routes.match({ topic: 'a' }, true, true)).toBeUndefined();
    expect(routes.match({ topic: 'a' }, true, false)).toMatchObject([{ handler: 'restored' }]);
    expect(routes.match({ topic: 'a' }, false, true)).toMatchObject([{ handler: 'restored' }]);
  });

  test('the first sent SUBSCRIBE without an answer gets early messages, and the next one after a refusal', () => {
    const routes = new SubscriptionRoutes();
    const changes = ['first', 'second'].map((name) => routes.subscribe('a', target(name), true));
    expect(handlers(routes, 'a', 1)).toEqual([]);
    changes[0]?.sent();
    expect(handlers(routes, 'a', 1)).toEqual(['first']);
    changes[1]?.sent();
    expect(handlers(routes, 'a', 1)).toEqual(['first']);
    changes[0]?.settle(false);
    expect(handlers(routes, 'a', 1)).toEqual(['second']);
  });

  test('an adopted session takes its handlers once, from the list or from the first client', () => {
    const known = (routes: Readonly<Pick<StoredRoutes, 'match'>>) =>
      ['a', 'b', 'c'].filter((topic) => routes.match({ topic }, false, false) !== undefined);
    const bind = (...filters: readonly string[]): FilterTarget[] => filters.map((filter) => [filter, target(filter)]);
    const routes = new StoredRoutes();
    routes.complete(bind('a'));
    expect([known(routes), routes.unnamed([])]).toEqual([[], false]);
    routes.adopt(bind('a'));
    routes.complete(bind('a', 'b'));
    expect([known(routes), routes.unnamed([])]).toEqual([['a'], false]);
    routes.adopt(undefined);
    expect([routes.unnamed([]), routes.unnamed(bind('a'))]).toEqual([true, false]);
    routes.complete(bind('a', 'b'));
    routes.complete(bind('c'));
    expect([known(routes), routes.unnamed([])]).toEqual([['a', 'b'], false]);
    // This client named nothing, so the subscriptions of the earlier process keep needing the client options.
    routes.adopt(undefined);
    routes.complete([]);
    routes.complete(bind('c'));
    expect([known(routes), routes.unnamed(bind('c'))]).toEqual([[], true]);
    routes.clear();
    expect(routes.unnamed([])).toBe(false);
  });

  test('a SUBSCRIBE without an identifier that failed does not change who gets messages', () => {
    const routes = new SubscriptionRoutes();
    routes.subscribe('a', target('numbered'), true).settle(true);
    routes.subscribe('+', undefined, true);
    const renewed = () => routes.subscribe('a', target('new'), false);
    renewed().settle(false);
    expect(routes.match({ topic: 'a' }, true, false)).toBeUndefined();
    // Without an answer the broker can have replaced the subscription.
    renewed().settle(undefined);
    expect(routes.match({ topic: 'a' }, true, false)).toMatchObject([{ handler: 'numbered' }]);
  });

  test('a filter that got an identifier later can still have stored messages without one', () => {
    const routes = new SubscriptionRoutes();
    routes.subscribe('a', target('old'), false).settle(true);
    routes.subscribe('a', target('new'), true).settle(true);
    routes.subscribe('+', target('always identified'), true).settle(true);
    routes.subscribe('unrelated', undefined, true);
    expect(routes.match({ topic: 'a' }, true, false)).toMatchObject([{ handler: 'new' }]);
    // The client options have a handler, and the message can belong to a subscription without one.
    expect(routes.match({ topic: 'a' }, true, true)).toBeUndefined();
  });

  class SharedIdentifier extends SubscriptionRoutes {
    protected override chooseIdentifier(): number {
      return 7;
    }
  }

  test('filters that share an identifier are told apart by the topic, also when one of them ends', () => {
    const routes = new SharedIdentifier();
    routes.subscribe('a/+', target('first'), true).settle(true);
    routes.subscribe('b', target('second'), true).settle(true);
    routes.subscribe('#', target('both'), true).settle(true);
    expect(handlers(routes, 'b', 7)).toEqual(['second', 'both']);
    routes.unsubscribe('#').settle(true);
    expect(handlers(routes, 'a/x', 7)).toEqual(['first']);
    routes.unsubscribe('a/+').settle(true);
    expect(handlers(routes, 'a/x', 7)).toEqual([]);
    expect(handlers(routes, 'b', 7)).toEqual(['second']);
  });

  test('the identifier of a filter never changes between versions', () => {
    // A stored broker session holds these numbers.
    expect(['a', 'sensors/+/temperature', '$share/workers/jobs/#', 'größe/#'].map(filterIdentifier)).toMatchInlineSnapshot(`
      [
        67905851,
        198997814,
        221009673,
        90466612,
      ]
    `);
    for (let index = 0; index < 10_000; index++) {
      const identifier = filterIdentifier(`site/${String(index)}/#`);
      expect(identifier >= 1 && identifier <= 268_435_455).toBe(true);
    }
  });

  test('on a connection without identifiers the filter finds a handler that has one', () => {
    const routes = new SubscriptionRoutes();
    routes.subscribe('a', target('earlier'), true).settle(true);
    routes.subscribe('b', undefined, true);
    expect(routes.match({ topic: 'a' }, true, true)).toBeUndefined();
    expect(routes.match({ topic: 'a' }, false, true)).toMatchObject([{ handler: 'earlier' }]);
  });
});

describe('a message for several handlers', () => {
  const message = (): ReceivedMessage => ({
    cmd: 'publish',
    topic: 'a',
    payload: Uint8Array.of(1, 2),
    correlationData: Uint8Array.of(3),
    qos: 0,
    dup: false,
    retain: false,
  });

  function routesFor(...callbacks: readonly MessageHandler[]) {
    const routes = new SubscriptionRoutes();
    for (const [index, callback] of callbacks.entries())
      routes.subscribe(['a', '+', '#'][index] ?? '', routeTarget(callback, portablePlatform.bytes), true).settle(true);
    return { routes, matched: routes.match({ topic: 'a', subscriptionIdentifiers: [1, 2, 3] }, true, true) ?? [] };
  }

  test('no handler sees what another one wrote', async () => {
    const seen: unknown[] = [];
    const change: MessageHandler = (received) => {
      seen.push([received.topic, [...received.payload], [...(received.correlationData ?? [])]]);
      received.topic = 'changed';
      received.payload.fill(9);
      received.correlationData?.fill(9);
    };
    await deliverTo(routesFor(change, change, change).matched, message());
    expect(seen).toEqual(Array.from({ length: 3 }, () => ['a', [1, 2], [3]]));
  });

  test('a single handler gets the bytes without a copy', () => {
    const received = vi.fn<MessageHandler>();
    const sent = message();
    void deliverTo(routesFor(received).matched, sent);
    expect(received.mock.calls[0]?.[0].payload).toBe(sent.payload);
    expect(received.mock.calls[0]?.[0].correlationData).toBe(sent.correlationData);
  });

  test('it rejects with the first failure after every handler settled', async () => {
    const failure = new Error('first');
    const slow = Promise.withResolvers<void>();
    const { matched } = routesFor(
      () => {
        throw failure;
      },
      async () => slow.promise,
    );
    const settled = vi.fn<(reason: unknown) => void>();
    const delivery = Promise.resolve(deliverTo(matched, message())).catch(settled);
    await vi.waitFor(async () => Promise.resolve());
    expect(settled).not.toHaveBeenCalled();
    slow.resolve();
    await delivery;
    expect(settled).toHaveBeenCalledExactlyOnceWith(failure);
  });
});
