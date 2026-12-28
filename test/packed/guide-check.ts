import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import { readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';

// Runs the examples of docs/migrate-from-mqttjs.md in a directory that has the package installed. With --mqttjs, it runs
// the MQTT.js examples instead, and the directory needs mqtt from the public registry.
const [consumer, flag] = process.argv.slice(2);
assert.ok(consumer !== undefined && consumer !== '', 'Expected a directory with the package installed');
const mqttjs = flag === '--mqttjs';
const port = process.env['MQTT_PORT'] ?? '1883';
const guide = readFileSync(new URL('../../docs/migrate-from-mqttjs.md', import.meta.url), 'utf8');

const pending: string[] = [];
let ran = 0;
const blocks = [...guide.matchAll(/^```([^\n]*)\n(.*?)\n```$/gmsu)];
assert.equal(
  guide.match(/^\s*(?:```|~~~)/gmu)?.length,
  blocks.length * 2,
  'A code block starts or ends in a form that this check does not read',
);
for (const [, language, content = ''] of blocks) {
  if (language === 'js') {
    pending.push(content);
    continue;
  }
  // Another language would leave an example out without a failure.
  assert.equal(language, 'text', 'A code block has to be js or text');
  assert.ok(pending.length > 0, 'An output block needs an example before it');
  for (const example of pending.splice(0)) {
    if (example.includes("import mqtt from 'mqtt'") !== mqttjs) continue;
    assert.match(example, /\b1883\b/u, 'An example has to name the port that this check replaces');
    ran += 1;
    const file = resolve(consumer, `guide-${String(ran)}.mjs`);
    writeFileSync(file, example.replaceAll(/\b1883\b/gu, port));
    const output = execFileSync(process.execPath, [file], { encoding: 'utf8', timeout: 10_000 });
    assert.equal(output.trim(), content);
  }
}
assert.equal(pending.length, 0, 'An example has no output block');
assert.ok(ran > 0);
console.log(`${String(ran)} migration guide examples passed`);
