import assert from 'node:assert/strict';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const [, , specifier, first] = process.argv;
assert.ok(specifier !== undefined && specifier !== '');
assert.ok(first === 'require' || first === 'import');
if (first === 'require') assert.strictEqual(require(specifier), await import(specifier), specifier);
else assert.strictEqual(await import(specifier), require(specifier), specifier);
