import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

export function readExample(path: string, heading: string, language: 'js' | 'ts'): string {
  const guide = readFileSync(new URL('../../' + path, import.meta.url), 'utf8');
  const section = ('\n' + guide).split('\n' + heading + '\n')[1]?.split('\n## ')[0];
  const blocks = section?.split('```' + language + '\n') ?? [];
  assert.equal(blocks.length, 2, `Expected one ${language} example under ${heading} in ${path}`);
  const [example, end] = blocks[1]?.split('\n```') ?? [];
  assert.ok(example !== undefined && example !== '' && end !== undefined, `Incomplete example under ${heading} in ${path}`);
  return example + '\n';
}
