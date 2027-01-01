import { spawnSync } from 'node:child_process';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { expect, test } from 'vitest';

test('the check names each public export, overload and field without a comment', () => {
  const root = mkdtempSync(join(tmpdir(), 'mqtt-comments-'));
  const script = resolve('lint/apiComments.ts');
  const run = () => spawnSync(process.execPath, [script], { cwd: root, encoding: 'utf8' });
  const write = (name: string, text: string) => {
    writeFileSync(join(root, 'dist', name + '.d.ts'), text);
  };
  try {
    mkdirSync(join(root, 'dist'));
    const exports = {
      '.': { workerd: { types: './dist/worker.d.ts', default: './dist/worker.js' }, default: './dist/index.js' },
      './node': { workerd: null, default: { types: './dist/node.d.ts', default: './dist/node.js' } },
    };
    writeFileSync(join(root, 'package.json'), JSON.stringify({ name: 'mqtt', type: 'module', exports }));
    const index = `export { open as connect, type Callable, type Handler, type Maker, type Mode, type Options } from './client.js';
/** A class. */
export declare class Client {
    private cache;
    /** Creates it. */
    constructor(name: string);
    /** Ends it. */
    close(): void;
}`;
    const client = `interface Limits {
    /** The limit. */
    maximum?: number;
}
/** The options. */
export interface Options extends Limits {
    kind: 'tcp';
    /** The address. */
    tls?: {
        /** The name. */
        name: string;
    };
}
/**
 * Opens by name.
 */
export declare function open(name: string): void;
/** Opens with options. */
// A line comment can follow.
export declare function open(options: Options): void;
/** Takes its fields from hidden types. */
export type Mode = (Fast & {}) | Slow;
interface Fast {
    /** The speed. */
    speed: number;
}
interface Slow {
    /** The pause. */
    pause: number;
}
/** Can be called. */
export interface Callable {
    /** Calls by name. */
    (name: string): void;
}
/** Takes its signatures from a hidden type. */
export type Maker = Hidden;
interface Hidden {
    /** Makes by name. */
    (name: string): void;
    /** Makes by size. */
    new (size: number): object;
}
/** A function type needs no second comment. */
export type Handler = () => void;
export interface Internal { field: string; }`;
    write('index', index);
    write('client', client);
    write('worker', '/** In a Worker. */\nexport declare const worker: string;');
    write('node', '/** In Node. */\nexport declare const node: string;');
    const complete = run();
    expect(complete.stderr).toBe('');
    expect(complete.status).toBe(0);

    write(
      'index',
      index.replace('/** A class. */', '/* A class. */').replace('/** Creates it. */', '').replace('/** Ends it. */', ''),
    );
    write(
      'client',
      [
        'The limit.',
        'Opens with options.',
        'The speed.',
        'The pause.',
        'Calls by name.',
        'Makes by name.',
        'Makes by size.',
      ].reduce((text, comment) => text.replace(`/** ${comment} */`, ''), client.replace('/** The name. */', '/** */')),
    );
    write('worker', 'export declare const worker: string;');
    write('node', 'export declare const node: string;');
    const incomplete = run();
    expect(incomplete.status).toBe(1);
    const reported = incomplete.stderr.split('\n').filter((line) => line.includes('has no description'));
    expect(reported).toEqual([
      'dist/client.d.ts:11 Options.name has no description',
      'dist/client.d.ts:20 open has no description',
      'dist/client.d.ts:25 Mode.speed has no description',
      'dist/client.d.ts:29 Mode.pause has no description',
      'dist/client.d.ts:3 Options.maximum has no description',
      'dist/client.d.ts:34 Callable() has no description',
      'dist/client.d.ts:40 Maker() has no description',
      'dist/client.d.ts:42 Maker.constructor has no description',
      'dist/index.d.ts:3 Client has no description',
      'dist/index.d.ts:6 Client.constructor has no description',
      'dist/index.d.ts:8 Client.close has no description',
      'dist/node.d.ts:1 node has no description',
      'dist/worker.d.ts:1 worker has no description',
    ]);
  } finally {
    rmSync(root, { recursive: true, force: true });
  }
});
