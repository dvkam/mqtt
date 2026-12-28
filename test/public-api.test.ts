import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { expect, test } from 'vitest';

test('the record follows each public name through aliases and omits unrelated declarations', () => {
  const root = mkdtempSync(join(tmpdir(), 'mqtt-api-'));
  const directory = join(root, '.type-fixtures/browser-api');
  const script = resolve('lint/publicApi.ts');
  const run = (...args: readonly string[]) => spawnSync(process.execPath, [script, ...args], { cwd: root, encoding: 'utf8' });
  const write = (name: string, text: string) => {
    writeFileSync(join(directory, name + '.d.ts'), text);
  };
  try {
    mkdirSync(directory, { recursive: true });
    mkdirSync(join(root, 'test'));
    mkdirSync(join(root, 'docs'));
    const guide = join(root, 'docs/public-types.md');
    const table = '## Public exports\n| `Client`, `browserOnly` | `mqtt` | A |\n| `Extra` | `mqtt/extra` | B |\n';
    writeFileSync(guide, table);
    const exports = {
      '.': { browser: './dist/browser.js', types: './dist/index.d.ts', import: './dist/index.js' },
      './extra': { types: './dist/extra.d.ts' },
    };
    writeFileSync(join(root, 'package.json'), JSON.stringify({ name: 'mqtt', type: 'module', exports }));
    write('index', "export { Session as Client } from './middle.js';");
    write('middle', "export { Session } from './session.js';");
    write('browser', 'export declare const browserOnly: never;');
    write('extra', "export * from './extraTypes.js';");
    write('extraTypes', 'export declare class Extra { flag: boolean; }');
    write(
      'session',
      `import type { Options as Input, Hidden } from './options.js';
export declare class Session {
    private cache;
    open(input: Omit<Input, 'unused' | 'enabled'>): void;
    read(): Input['enabled'];
}
export declare function internal(input: Hidden): void;`,
    );
    const options = `declare const brand: unique symbol;
type State = { readonly [brand]: true; next?: State };
export interface Options { state: State; enabled: boolean; unused: Hidden; }
export interface Hidden { secret: number; }`;
    write('options', options);
    const update = run('--write');
    expect(update.status).toBe(0);
    const file = join(root, 'test/public-api.txt');
    const record = readFileSync(file, 'utf8');
    for (const name of ['Client', 'Session', 'browserOnly', 'Extra', 'Options', 'State', 'enabled: boolean', 'unique symbol']) {
      expect(record).toContain(name);
    }
    expect(record).not.toMatch(/cache|internal|Hidden|secret|\r/u);

    write('options', options.replace('number', 'string').replaceAll('\n', '\r\n'));
    const unchanged = run();
    expect(unchanged.status).toBe(0);
    write('options', options.replace('next?', 'next'));
    write('extra', "export type * from './extraTypes.js';");
    write('index', "export type { Session as Client } from './middle.js';");
    const changed = run();
    expect(changed.status).toBe(1);
    expect(changed.stdout).toContain('next?: State');
    expect(changed.stdout).toContain('next: State');
    expect(changed.stdout).toContain('export type { Session as Client }');
    expect(changed.stdout).toContain('export type *');
    expect(changed.stderr).toContain('pnpm api:write');
    expect(readFileSync(file, 'utf8')).toBe(record);
    write('options', options);
    write('index', "export { Session as Client } from './middle.js';");
    write('extra', "export * from './extraTypes.js';");
    writeFileSync(guide, table.replace('mqtt/extra', 'mqtt'));
    const stale = run();
    expect(stale.status).toBe(1);
    expect(stale.stderr).toContain('mqtt/extra Extra');
    expect(stale.stderr).toContain('mqtt Extra');
    expect(stale.stderr).toContain('playground');
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
}, 30_000);
