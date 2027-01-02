import assert from 'node:assert/strict';
import { globSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

// Copies each `ts` example of the guides into a file of its own, for the projects in test/types/examples to check. The
// packed tests run the `js` examples for this client in the README and the guides against a broker.
const output = '.type-fixtures/examples';
rmSync(output, { recursive: true, force: true });
for (const platform of ['node', 'portable', 'react-native']) mkdirSync(join(output, platform), { recursive: true });

// An example without an import is a fragment that continues from a connected session. Any other example has to open its own.
const fragmentContext = `
declare const session: import('durable-mqtt/portable').ClientSession;
declare const client: import('durable-mqtt/portable').ClientSession;
`;

const count = { node: 0, portable: 0, 'react-native': 0 };
for (const page of ['README.md', ...globSync(['docs/**/*.md', 'engineering/**/*.md'], { exclude: ['**/node_modules/**'] })]) {
  const lines = readFileSync(page, 'utf8').split(/\r?\n/u);
  for (const [index, line] of lines.entries()) {
    // Also finds a fence in a quotation or a list, so that the assertion below refuses it.
    if (!/^[\s>*+\-\d.)]*(?:`{3,}|~{3,})\s*(?:[cm]?ts|typescript|tsx)\b/iu.test(line)) continue;
    assert.equal(line, '```ts', `${page}:${String(index + 1)} Start a TypeScript example with \`\`\`ts`);
    const end = lines.indexOf('```', index);
    assert.ok(end > index, `${page}:${String(index + 1)} The example has no end`);
    const example = lines.slice(index + 1, end).join('\n');
    // These entries work without Node, so their examples are checked with the DOM types only. An example for React Native
    // resolves the package with the condition that such an application uses.
    const platform = /['"]react-native[\w-]*['"]/u.test(example)
      ? 'react-native'
      : /['"]durable-mqtt\/(?:browser|codec|portable)['"]/u.test(example)
        ? 'portable'
        : 'node';
    const file = join(output, platform, `${page}.${String(index + 1)}.ts`);
    mkdirSync(dirname(file), { recursive: true });
    // The empty lines give an error the line number it has in the page.
    writeFileSync(file, '\n'.repeat(index + 1) + example + '\n' + (/^import\b/mu.test(example) ? '' : fragmentContext));
    count[platform] += 1;
  }
}
assert.ok(
  Object.values(count).every((examples) => examples > 0),
  'The guides have no TypeScript example for one of the platforms',
);
console.log(
  `${String(count.node)} TypeScript examples to check with Node types, ${String(count.portable)} without and ${String(count['react-native'])} for React Native`,
);
