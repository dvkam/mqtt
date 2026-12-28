import { describe, expect, test, vi } from 'vitest';
import { portablePlatform } from '../src/portablePlatform.js';
import type { SubscriptionHandler, SubscriptionMessage } from '../src/session.js';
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
  const found = routes.match({ topic, ...(identifiers.length === 0 ? {} : { subscriptionIdentifiers: identifiers }) }, true);
  return (found ?? []).map(({ handler }: Readonly<{ handler: unknown }>) => handler);
}

describe('the routes of a session', () => {
  test('a message with identifiers goes once to each of their handlers whose filter matches', () => {
    const routes = new SubscriptionRoutes();
    const first = routes.subscribe('a/#', target('first'), true);
    const second = routes.subscribe('a/+', target('second'), true);
    first?.settle(true);
    second?.settle(true);
    expect([first?.identifier, second?.identifier]).toEqual([1, 2]);
    expect(handlers(routes, 'a/b', 1)).toEqual(['first']);
    expect(handlers(routes, 'a/b', 2, 1, 2)).toEqual(['second', 'first']);
    expect(handlers(routes, 'a/b/c', 1, 2)).toEqual(['first']);
    expect(handlers(routes, 'a/b', 3)).toEqual([]);
  });

  test('a message without identifiers goes to every handler whose filter matches', () => {
    const routes = new SubscriptionRoutes();
    routes.subscribe('a/#', target('first'), false)?.settle(true);
    routes.subscribe('$share/group/a/+', target('shared'), false)?.settle(true);
    routes.subscribe('$share/group/+/x', target('system'), false)?.settle(true);
    expect(handlers(routes, 'a/b')).toEqual(['first', 'shared']);
    expect(handlers(routes, '$SYS/x')).toEqual([]);
  });

  test('a message without an identifier belongs to a subscription without one', () => {
    const routes = new SubscriptionRoutes();
    routes.subscribe('a/#', target('first'), true)?.settle(true);
    // Only a broker that ignores identifiers can send this one.
    expect(handlers(routes, 'a/b')).toEqual(['first']);
    expect(routes.subscribe('a/b', undefined, true)).toBeUndefined();
    expect(handlers(routes, 'a/b')).toEqual([]);
    expect(handlers(routes, 'a/b', 1)).toEqual(['first']);
  });

  test('a new handler takes over when the broker accepts it, and a refusal keeps the old one', () => {
    const routes = new SubscriptionRoutes();
    routes.subscribe('a', target('old'), true)?.settle(true);
    const refused = routes.subscribe('a', target('refused'), true);
    expect(handlers(routes, 'a', 1)).toEqual(['old']);
    // The broker can send retained messages before the SUBACK.
    expect(handlers(routes, 'a', 2)).toEqual(['refused']);
    refused?.settle(false);
    expect(handlers(routes, 'a', 1, 2)).toEqual(['old']);
    routes.subscribe('a', target('new'), true)?.settle(true);
    expect(handlers(routes, 'a', 1, 2)).toEqual([]);
    expect(handlers(routes, 'a', 3)).toEqual(['new']);
  });

  test('without identifiers a new filter gets early messages and a replacement waits for its SUBACK', () => {
    const routes = new SubscriptionRoutes();
    const first = routes.subscribe('a', target('old'), false);
    expect(handlers(routes, 'a')).toEqual(['old']);
    first?.settle(true);
    const second = routes.subscribe('a', target('new'), false);
    expect(handlers(routes, 'a')).toEqual(['old']);
    second?.settle(true);
    expect(handlers(routes, 'a')).toEqual(['new']);
  });

  test('the same handler keeps its identifier, unless another command for the filter is pending', () => {
    const routes = new SubscriptionRoutes();
    routes.subscribe('a', target('same'), true)?.settle(true);
    const again = routes.subscribe('a', target('same'), true);
    expect(again?.identifier).toBe(1);
    again?.settle(false);
    expect(handlers(routes, 'a', 1)).toEqual(['same']);
    const removed = routes.unsubscribe('a');
    const added = routes.subscribe('a', target('same'), true);
    expect(added?.identifier).toBe(2);
    removed?.settle(true);
    added?.settle(true);
    expect(handlers(routes, 'a', 1, 2)).toEqual(['same']);
    expect(routes.subscribe('a', target('same'), false)?.identifier).toBe(0);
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
        routes.subscribe('a', target('zero'), true)?.settle(true);
        const changes = steps.map((step) =>
          step === undefined ? routes.unsubscribe('a') : routes.subscribe('a', target(step), true),
        );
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
    expect(routes.unsubscribe('a')).toBeUndefined();
    expect(routes.empty).toBe(true);
    const change = routes.subscribe('a', target('only'), true);
    change?.settle(true);
    change?.settle(false);
    expect(handlers(routes, 'a', 1)).toEqual(['only']);
  });

  test('a subscription without a handler replaces the one with a handler', () => {
    const routes = new SubscriptionRoutes();
    routes.subscribe('a', target('old'), true)?.settle(true);
    const plain = routes.subscribe('a', undefined, true);
    expect(plain?.identifier).toBe(0);
    plain?.settle(true);
    expect(routes.empty).toBe(true);
    expect(handlers(routes, 'a', 1)).toEqual([]);
  });

  test('a cleared session has no handlers, and an answer of the old session changes nothing', () => {
    const routes = new SubscriptionRoutes();
    routes.subscribe('a', target('old'), true)?.settle(true);
    const [route] = routes.match({ topic: 'a' }, true) ?? [];
    const pending = routes.subscribe('a', target('pending'), true);
    routes.clear();
    expect(route?.active).toBe(false);
    pending?.settle(true);
    expect(routes.empty).toBe(true);
    // The identifier is new, because the broker can still hold messages for the old ones.
    expect(routes.subscribe('a', target('next'), true)?.identifier).toBe(3);
  });

  test('an adopted broker session can hold subscriptions without identifiers', () => {
    const routes = new SubscriptionRoutes();
    routes.adopt(() => 0);
    routes.subscribe('a', target('own'), true)?.settle(true);
    expect(handlers(routes, 'a')).toEqual([]);
    expect(handlers(routes, 'a', 1)).toEqual(['own']);
  });

  test('an adopted broker session gets identifiers that an earlier process hardly used', () => {
    const routes = new SubscriptionRoutes();
    routes.adopt(() => 0.5);
    expect(routes.subscribe('a', target('own'), true)?.identifier).toBe(134_217_728);
    routes.adopt(() => 1 - Number.EPSILON);
    expect(routes.subscribe('a', target('own'), true)?.identifier).toBe(268_435_455);
    expect(routes.subscribe('b', target('own'), true)?.identifier).toBe(1);
  });

  test('on a connection without identifiers the filter finds a handler that has one', () => {
    const routes = new SubscriptionRoutes();
    routes.subscribe('a', target('earlier'), true)?.settle(true);
    routes.subscribe('b', undefined, true);
    expect(routes.match({ topic: 'a' }, true)).toBeUndefined();
    expect(routes.match({ topic: 'a' }, false)).toMatchObject([{ handler: 'earlier' }]);
  });
});

describe('a message for several handlers', () => {
  const message = (): SubscriptionMessage => ({
    cmd: 'publish',
    topic: 'a',
    payload: Uint8Array.of(1, 2),
    correlationData: Uint8Array.of(3),
    qos: 0,
    dup: false,
    retain: false,
  });

  function routesFor(...callbacks: readonly SubscriptionHandler[]) {
    const routes = new SubscriptionRoutes();
    for (const [index, callback] of callbacks.entries())
      routes.subscribe(['a', '+', '#'][index] ?? '', routeTarget(callback, portablePlatform.bytes), true)?.settle(true);
    return { routes, matched: routes.match({ topic: 'a', subscriptionIdentifiers: [1, 2, 3] }, true) ?? [] };
  }

  test('no handler sees what another one wrote', async () => {
    const seen: unknown[] = [];
    // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The handler writes `received` on purpose, to check that no other handler sees the change. A read-only parameter type would be false and would remove that check.
    const change: SubscriptionHandler = (received) => {
      seen.push([received.topic, [...received.payload], [...(received.correlationData ?? [])]]);
      received.topic = 'changed';
      received.payload.fill(9);
      received.correlationData?.fill(9);
    };
    await deliverTo(routesFor(change, change, change).matched, message());
    expect(seen).toEqual(Array.from({ length: 3 }, () => ['a', [1, 2], [3]]));
  });

  test('a single handler gets the bytes without a copy', () => {
    const received = vi.fn<SubscriptionHandler>();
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

  test('a handler that ends another subscription stops its call', async () => {
    const late = vi.fn<() => void>();
    const { routes, matched } = routesFor(() => {
      routes.unsubscribe('+')?.settle(true);
    }, late);
    await deliverTo(matched, message());
    expect(late).not.toHaveBeenCalled();
  });
});
