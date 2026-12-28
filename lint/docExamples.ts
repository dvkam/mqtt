import assert from 'node:assert/strict';
import { globSync, mkdirSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';

// Copies each `ts` example of the guides into a file of its own, for the projects in test/types/examples to check. The
// packed tests run the `js` examples of the README and the guides against a broker.
const output = '.type-fixtures/examples';
rmSync(output, { recursive: true, force: true });
for (const platform of ['node', 'browser']) mkdirSync(join(output, platform), { recursive: true });

let count = 0;
for (const page of ['README.md', ...globSync('docs/**/*.md', { exclude: ['**/node_modules/**'] })]) {
  const lines = readFileSync(page, 'utf8').split(/\r?\n/u);
  for (const [index, line] of lines.entries()) {
    if (!/^\s*(?:`{3,}|~{3,})\s*(?:ts|typescript|tsx)\b/iu.test(line)) continue;
    assert.equal(line, '```ts', `${page}:${String(index + 1)} Start a TypeScript example with \`\`\`ts`);
    const end = lines.indexOf('```', index);
    assert.ok(end > index, `${page}:${String(index + 1)} The example has no end`);
    const example = lines.slice(index + 1, end).join('\n');
    // A browser project has no Node types, so its examples are checked without them.
    const platform = example.includes("'mqtt/browser'") ? 'browser' : 'node';
    const file = join(output, platform, `${page}.${String(index + 1)}.ts`);
    mkdirSync(dirname(file), { recursive: true });
    // The empty lines give an error the line number it has in the page.
    writeFileSync(file, '\n'.repeat(index + 1) + example + '\n');
    count += 1;
  }
}
assert.ok(count > 0, 'The guides have no TypeScript example');
console.log(`${String(count)} TypeScript examples to check`);
