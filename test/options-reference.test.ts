import { globSync, readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { expect, test } from 'vitest';

const root = fileURLToPath(new URL('..', import.meta.url));
// A checkout on Windows can have CRLF.
const read = (path: string): string => readFileSync(root + path, 'utf8').replaceAll('\r\n', '\n');

/** The members of an interface or an object type, each with the default that its comment states. */
function members(name: string): Map<string, string | undefined> {
  const declaration = new RegExp(String.raw`^export (?:interface|type) ${name}\b[^;]*?\{\n(.*?)^\}`, 'msu');
  for (const file of globSync('src/*.ts', { cwd: root })) {
    const body = declaration.exec(read(file))?.[1];
    if (body === undefined) continue;
    const found = new Map<string, string | undefined>();
    for (const [, comment = '', option = ''] of body.matchAll(/^ {2}(?:\/\*\*(.*?)\*\/\s+)?(?:readonly )?(\w+)\??:/gmsu)) {
      const text = comment.replaceAll(/\s*\n\s*\*\s*/gu, ' ');
      found.set(option, /\bDefaults to (.+?)(?:\.(?:\s|$)|, | \()/u.exec(text)?.[1]);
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
  for (const [, option = '', cells = ''] of section.matchAll(/^\| `(\w+)` \| (.+?) \|$/gmu)) table.set(option, cells.split(' | '));
  return table;
}

const internal = ['session', 'onSessionState', 'maximumPacketSize', 'toBytes'];
const byteClient = [
  'PortableOptions',
  'ByteClientOptions',
  'SessionOptions',
  'NativeWriteLimits',
  'PublicationLimits',
  'SubscriptionLimits',
];

for (const [heading, types] of [
  ['## Client factories', [...byteClient, 'TcpClientOptions', 'WebSocketClientOptions', 'BrowserClientOptions']],
  ['## Reconnecting client', ['ReconnectOptions']],
  ['## `subscribe()`', ['SubscriptionFlags', 'SubscribeOptions']],
  ['## `disconnect()`', ['DisconnectOptions']],
  ['## `watchPageLifecycle()`', ['PageLifecycleOptions']],
] as const) {
  test(`docs/options.md lists the options and defaults under "${heading}"`, () => {
    const expected = new Map<string, string | undefined>();
    const wrong: string[] = [];
    for (const type of types) {
      for (const [option, initial] of members(type)) {
        if (type === 'PortableOptions' && internal.includes(option)) continue;
        const earlier = expected.get(option);
        // ByteClientOptions replaces cleanStart of the internal PortableOptions.
        if (earlier !== undefined && initial !== undefined && earlier !== initial && option !== 'cleanStart')
          wrong.push(`The comments of ${option} state two defaults, ${earlier} and ${initial}`);
        expected.set(option, initial ?? earlier);
      }
    }
    const documented = rows('docs/options.md', heading);
    expect([...documented.keys()].toSorted()).toEqual([...expected.keys()].toSorted());
    for (const [option, [stated = '']] of documented) {
      const initial = expected.get(option);
      const matches = initial === undefined ? stated === 'None' || stated === 'Required' : stated === initial;
      if (!matches) wrong.push(`${option} is ${stated} in the table and ${String(initial)} in the source`);
    }
    expect(wrong).toEqual([]);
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

test('docs/publishing.md lists every option of publish()', () => {
  const properties = members('PublishProperties');
  const expected = [...members('PublishOptions').keys(), ...properties.keys()];
  expect(properties.size).toBeGreaterThan(5);
  expect([...rows('docs/publishing.md', '## Options').keys()].toSorted()).toEqual(expected.toSorted());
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
