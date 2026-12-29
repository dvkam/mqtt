import { globSync, readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { expect, test } from 'vitest';

const root = fileURLToPath(new URL('..', import.meta.url));
// A checkout on Windows can have CRLF.
const read = (path: string): string => readFileSync(root + path, 'utf8').replaceAll('\r\n', '\n');

interface Member {
  readonly required: boolean;
  /** The default that the comment states. */
  readonly initial: string | undefined;
}

/** The members of an interface or an object type. */
function members(name: string): Map<string, Member> {
  const declaration = new RegExp(String.raw`^export (?:interface|type) ${name}\b[^;]*?\{\n(.*?)^\}`, 'msu');
  for (const file of globSync('src/*.ts', { cwd: root })) {
    const body = declaration.exec(read(file))?.[1];
    if (body === undefined) continue;
    const found = new Map<string, Member>();
    const pattern = /^ {2}(?:\/\*\*((?:(?!\*\/).)*)\*\/\s+)?(?:readonly )?(\w+)(\??)[:(<]/gmsu;
    for (const [, comment = '', option = '', optional] of body.matchAll(pattern)) {
      const text = comment.replaceAll(/\s*\n\s*\*\s*/gu, ' ');
      const initial = /\bDefaults to (.+?)(?:\.(?:\s|$)|, | \()/u.exec(text)?.[1];
      found.set(option, { required: optional === '', initial });
    }
    return found;
  }
  throw new Error(`No type ${name} in src`);
}

/** The first capture of every match, in order. */
function captures(text: string, pattern: Readonly<RegExp>): string[] {
  const found: string[] = [];
  for (const [, capture = ''] of text.matchAll(pattern)) found.push(capture);
  return found;
}

/** The rows of the first table below a heading, by option. */
function rows(page: string, heading: string): Map<string, readonly string[]> {
  const section = read(page).split(`\n${heading}\n`)[1]?.split('\n## ')[0] ?? '';
  const table = new Map<string, readonly string[]>();
  for (const [, option = '', cells = ''] of section.matchAll(/^\| `(\w+)` \| (.+?) \|$/gmu)) {
    if (table.has(option)) throw new Error(`${page} lists ${option} twice under "${heading}"`);
    table.set(option, cells.split(' | '));
  }
  return table;
}

const internal = ['createAuthentication', 'createDelivery', 'session', 'onSessionState', 'maximumPacketSize', 'toBytes'];
const limits = ['PublicationLimits', 'SubscriptionLimits', 'NativeWriteLimits', 'SessionOptions', 'DeliveryOptions'];
const byteClient = ['PortableOptions', ...limits, 'ByteClientOptions'];
const factories = {
  TCP: [...byteClient, 'TcpClientOptions'],
  WebSocket: [...byteClient, 'WebSocketClientOptions'],
  browser: [...limits, 'BrowserClientOptions'],
  'custom transport': byteClient,
} as const;

/** The options of several types that a factory takes together. A later type replaces an option of an earlier one. */
function options(types: readonly string[]): Map<string, Member> {
  const all = new Map<string, Member>();
  for (const type of types) {
    for (const [option, member] of members(type))
      if (type !== 'PortableOptions' || !internal.includes(option)) all.set(option, member);
  }
  return all;
}

test('docs/options.md names the factories that take each option', () => {
  const documented = rows('docs/options.md', '## Client factories');
  const wrong: string[] = [];
  const taken = new Map<string, Map<string, Member>>();
  for (const [factory, types] of Object.entries(factories)) taken.set(factory, options(types));
  for (const [option, cells] of documented) {
    const names = [...taken.keys()].filter((factory) => taken.get(factory)?.has(option) === true);
    const expected = names.length === taken.size ? '' : names.join(', ');
    const stated = cells[3]?.trim() ?? '';
    if (stated !== expected) wrong.push(`${option} is in "${expected}" and not in "${stated}"`);
  }
  expect(wrong).toEqual([]);
});

for (const [heading, sources] of [
  ['## Client factories', Object.values(factories)],
  ['## Reconnecting client', [['ReconnectOptions']]],
  ['## `subscribe()`', [['SubscriptionFlags', 'SubscribeOptions']]],
  ['## `reauthenticate()`', [['ReauthenticateOptions']]],
  ['## `disconnect()`', [['DisconnectOptions']]],
  ['## `watchPageLifecycle()`', [['PageLifecycleOptions']]],
] as const) {
  test(`docs/options.md lists the options and defaults under "${heading}"`, () => {
    const documented = rows('docs/options.md', heading);
    const declared = new Set<string>();
    const wrong: string[] = [];
    for (const types of sources) {
      for (const [option, { required, initial }] of options(types)) {
        declared.add(option);
        const expected = initial ?? (required ? 'Required' : 'None');
        const stated = documented.get(option)?.[0];
        if (stated !== expected) wrong.push(`${option} is ${String(stated)} in the table and ${expected} in ${types.join(', ')}`);
      }
    }
    expect(wrong).toEqual([]);
    expect([...documented.keys()].toSorted()).toEqual([...declared].toSorted());
  });

  test(`docs/options.md says which options under "${heading}" the playground uses`, () => {
    const source = read('playground/src/api.ts');
    const wrong: string[] = [];
    for (const [option, [, stated]] of rows('docs/options.md', heading)) {
      const used = new RegExp(String.raw`(?<![.\w])${option}(?:[,(]|: | \})`, 'u').test(source) ? 'Yes' : 'No';
      if (stated !== used) wrong.push(`${option} should say ${used}`);
    }
    expect(wrong, 'Add the option to the playground or say No').toEqual([]);
  });
}

test('the code uses the defaults that docs/options.md states', () => {
  const written = new Map([
    ['1 MiB', '1024 * 1024'],
    ['1,000', '1000'],
    ['1,024', '1024'],
    ['3,000', '3000'],
    ['30,000', '30_000'],
    ['`Infinity`', 'Number.POSITIVE_INFINITY'],
    ['`Math.random`', 'Math.random'],
  ]);
  const code = globSync('src/*.ts', { cwd: root }).map(read).join('\n');
  const documented = new Map([
    ...rows('docs/options.md', '## Client factories'),
    ...rows('docs/options.md', '## Reconnecting client'),
    ...rows('docs/options.md', '## `watchPageLifecycle()`'),
  ]);
  const wrong: string[] = [];
  // The other defaults are computed or sit in a validator, and the tests of those options cover them.
  for (const option of [
    'maxPendingPublishes',
    'maxPendingPublishBytes',
    'maxWaitingPublishes',
    'maxWaitingPublishBytes',
    'maxPendingSubscriptions',
    'maxPendingSubscriptionBytes',
    'maxBufferedBytes',
    'connectTimeoutMs',
    'timeoutMs',
    'initialDelayMs',
    'maxDelayMs',
    'maxAttempts',
    'resume',
    'random',
    'checkAfterMs',
  ]) {
    const stated = documented.get(option)?.[0] ?? '';
    const value = (written.get(stated) ?? stated).replaceAll('*', String.raw`\*`);
    if (!new RegExp(String.raw`\b${option}(?: = |, )${value}(?![\w. ]*\*|\w)`, 'u').test(code))
      wrong.push(`${option} is not ${stated} in the code`);
  }
  expect(wrong).toEqual([]);
});

test('docs/publishing.md lists every option of publish()', () => {
  const properties = new Map([...members('PublishProperties'), ...members('PublicationTag')]);
  const own = members('PublishOptions');
  expect(properties.size).toBeGreaterThan(5);
  const documented = rows('docs/publishing.md', '## Options');
  expect([...documented.keys()].toSorted()).toEqual([...own.keys(), ...properties.keys()].toSorted());
  const wrong: string[] = [];
  for (const [option, { initial }] of own) {
    if (initial !== undefined && documented.get(option)?.[1]?.includes(`Defaults to ${initial}.`) !== true)
      wrong.push(`${option} defaults to ${initial}`);
  }
  expect(wrong).toEqual([]);
});

test('docs/errors.md has a row for every error code', () => {
  const codes = captures(read('src/mqttError.ts'), /^ {2}\| '(ERR_MQTT_\w+)'/gmu);
  expect(codes.length).toBeGreaterThan(10);
  const documented = new Set(captures(read('docs/errors.md'), /^\| `(ERR_MQTT_\w+)` \|/gmu));
  expect([...documented].toSorted()).toEqual(codes.toSorted());
});

test('no example publishes to a topic with a wildcard', () => {
  // The migration guide shows this topic because the call rejects.
  const allowed = 'guide/#';
  const wrong: string[] = [];
  for (const page of [
    'README.md',
    ...globSync('docs/**/*.md', { cwd: root, exclude: ['docs/baseline/**', '**/node_modules/**'] }),
  ]) {
    for (const topic of captures(read(page), /\bpublish(?:Async)?\(\s*['"`]([^'"`]*[+#][^'"`]*)['"`]/gu))
      if (topic !== allowed) wrong.push(`${page} publishes to ${topic}`);
  }
  expect(wrong).toEqual([]);
});
