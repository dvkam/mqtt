import assert from 'node:assert/strict';
import { spawnSync } from 'node:child_process';
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { relative, resolve, sep } from 'node:path';
import {
  isClassDeclaration,
  isConstructorDeclaration,
  isExportDeclaration,
  isExportSpecifier,
  isExpressionWithTypeArguments,
  isIdentifier,
  isImportDeclaration,
  isImportSpecifier,
  isIndexedAccessTypeNode,
  isLiteralTypeNode,
  isMethodSignatureDeclaration,
  isPrivateIdentifier,
  isPrivateKeyword,
  isPropertySignatureDeclaration,
  isSourceFile,
  isStringLiteral,
  isTypeAliasDeclaration,
  isTypeReferenceNode,
  isVariableDeclaration,
  type Node,
} from 'typescript/ast';
import { API, ModuleKind, SymbolFlags, type Symbol as TsSymbol } from 'typescript/sync';

// test:types emits the package declarations here without comments.
const directory = resolve('.type-fixtures/browser-api');
const record = 'test/public-api.txt';
const manifest: unknown = JSON.parse(readFileSync('package.json', 'utf8'));
assert.ok(manifest !== null && typeof manifest === 'object' && 'exports' in manifest);
assert.ok('name' in manifest && typeof manifest.name === 'string');
const packageName = manifest.name;
const exported = new Set<string>();
const paths = new Map<string, Set<string>>();
const lines: string[] = [];
function targets(entry: string, condition: string, value: unknown): void {
  if (typeof value === 'string') {
    assert.match(value, /^\.\/dist\/.+\.(?:d\.ts|js)$/u);
    lines.push(entry + condition + ' = ' + value);
    const file = value.slice('./dist/'.length).replace(/\.js$/u, '.d.ts');
    const names = paths.get(file) ?? new Set<string>();
    names.add(entry);
    paths.set(file, names);
    return;
  }
  // A null target closes the entry for that condition.
  if (value === null) {
    lines.push(entry + condition + ' = null');
    return;
  }
  assert.ok(typeof value === 'object');
  for (const [key, nested] of Object.entries(value)) targets(entry, condition + ' ' + key, nested);
}

assert.ok(manifest.exports !== null && typeof manifest.exports === 'object');
for (const [path, conditions] of Object.entries(manifest.exports)) {
  assert.match(path, /^\.(?:\/[^ ]+)?$/u);
  targets(packageName + path.slice(1), '', conditions);
}
assert.ok(paths.size > 0);

function publicApi(): string {
  using api = new API({ runExternalCode: false });
  const roots = [...paths.keys()].map((file) => resolve(directory, file));
  const program = api.createProgram(roots, { module: ModuleKind.NodeNext, types: ['node'] });
  const { checker } = program.getProject();
  const files = new Map<string, Map<number, string>>();
  type Selection = ReadonlySet<string> | undefined;
  const seen = new Map<number, Selection>();
  const pending: { symbol: TsSymbol; selection: Selection }[] = [];
  for (const [file, names] of paths) {
    const module = checker.getSymbolOfSourceFile(resolve(directory, file));
    assert.ok(module, 'Missing declaration module ' + file);
    for (const symbol of checker.getExportsOfModule(module)) {
      pending.push({ symbol, selection: undefined });
      for (const entry of names) exported.add(entry + ' ' + symbol.name);
    }
    const source = program.getSourceFile(resolve(directory, file));
    assert.ok(source);
    for (const statement of source.statements) {
      if (isExportDeclaration(statement) && !statement.exportClause) lines.push(file + ' ' + statement.getText());
    }
  }

  // A type can appear through several selections and also as a whole. A full reference wins.
  for (const { symbol, selection } of pending) {
    const previous = seen.get(symbol.id);
    if (seen.has(symbol.id) && previous === undefined) continue;
    const visible = selection === undefined ? undefined : new Set([...(previous ?? []), ...selection]);
    if (visible !== undefined && visible.size === previous?.size) continue;
    seen.set(symbol.id, visible);
    if ((symbol.flags & SymbolFlags.Alias) !== 0) {
      const target = checker.getImmediateAliasedSymbol(symbol);
      assert.ok(target !== undefined && !checker.isUnknownSymbol(target), 'Unresolved alias ' + symbol.name);
      pending.push({ symbol: target, selection: visible });
    }

    for (const handle of symbol.declarations) {
      if (relative(directory, handle.path).startsWith('..' + sep)) continue;
      const node = handle.resolve();
      assert.ok(node, 'Could not resolve ' + symbol.name);
      if (isSourceFile(node)) {
        for (const item of checker.getExportsOfModule(symbol)) pending.push({ symbol: item, selection: undefined });
        continue;
      }
      const file = relative(directory, node.getSourceFile().fileName).split(sep).join('/');
      const declarations = files.get(file) ?? new Map<number, string>();
      // Keep only this specifier. Other names in the same import can belong to internal declarations.
      if (isExportSpecifier(node)) {
        const statement = node.parent.parent;
        assert.ok(isExportDeclaration(statement));
        const from = statement.moduleSpecifier?.getText();
        declarations.set(
          node.pos,
          `export ${statement.isTypeOnly ? 'type ' : ''}{ ${node.getText()} }${from === undefined ? '' : ' from ' + from};`,
        );
      } else if (isImportSpecifier(node)) {
        const statement = node.parent.parent.parent;
        assert.ok(isImportDeclaration(statement));
        const prefix = statement.importClause?.phaseModifier === undefined ? 'import' : 'import type';
        declarations.set(node.pos, `${prefix} { ${node.getText()} } from ${statement.moduleSpecifier.getText()};`);
      } else {
        const statement = isVariableDeclaration(node) ? node.parent.parent : node;
        if (!isSourceFile(statement.parent)) continue;
        // Follow references only in the parts that a caller sees. A hidden member can lead to a whole internal module.
        const source = statement.getSourceFile().text;
        const identifiers: Node[] = [];
        const children: Node[] = [statement];
        let text = '';
        let start = statement.getStart();
        while (children.length > 0) {
          const child = children.pop();
          assert.ok(child);
          const parts = [...child.childrenIter()];
          const hidden =
            isClassDeclaration(child.parent) &&
            !isConstructorDeclaration(child) &&
            (parts.some(isPrivateKeyword) || parts.some(isPrivateIdentifier));
          const omitted =
            visible !== undefined &&
            (isPropertySignatureDeclaration(child) || isMethodSignatureDeclaration(child)) &&
            (child.parent === statement || (isTypeAliasDeclaration(statement) && child.parent === statement.type)) &&
            !visible.has(child.name.getText());
          if (hidden || omitted) {
            text += source.slice(start, child.getFullStart());
            start = child.getEnd();
          } else if (isIdentifier(child)) {
            // The declaration's own name would turn a partial selection into a reference to every member.
            if (child.parent !== node) identifiers.push(child);
          } else children.push(...parts.reverse());
        }
        declarations.set(statement.pos, text + source.slice(start, statement.getEnd()));
        const symbols = checker.getSymbolAtLocation(identifiers);
        for (const [i, id] of identifiers.entries()) {
          const reference = symbols[i];
          if (reference === undefined) continue;
          let keys: Selection;
          const type = id.parent;
          const outer = type.parent;
          // ByteClientOptions omits the session lease and browser options read just one handler by name.
          if (isTypeReferenceNode(type)) {
            if (
              isIndexedAccessTypeNode(outer) &&
              outer.objectType === type &&
              isLiteralTypeNode(outer.indexType) &&
              isStringLiteral(outer.indexType.literal)
            ) {
              keys = new Set([outer.indexType.literal.text]);
            } else if (
              (isTypeReferenceNode(outer) || isExpressionWithTypeArguments(outer)) &&
              outer.typeArguments?.[0] === type &&
              ['Omit', 'Pick'].includes((isTypeReferenceNode(outer) ? outer.typeName : outer.expression).getText())
            ) {
              const names = new Set<string>();
              for (const property of checker.getPropertiesOfType(checker.getTypeAtLocation(outer))) names.add(property.name);
              keys = names;
            }
          }
          pending.push({ symbol: reference, selection: keys });
        }
      }
      files.set(file, declarations);
    }
  }

  lines.push('', '## Exports', ...[...exported].sort());
  for (const file of [...files.keys()].sort()) {
    lines.push('', '## ' + file);
    const declarations = files.get(file);
    assert.ok(declarations);
    for (const pos of [...declarations.keys()].sort((a, b) => a - b)) lines.push(declarations.get(pos) ?? '');
  }
  return (lines.join('\n') + '\n').replaceAll('\r\n', '\n');
}

const actual = publicApi();
if (process.argv[2] === '--write') {
  writeFileSync(record, actual);
} else if (!existsSync(record) || readFileSync(record, 'utf8').replaceAll('\r\n', '\n') !== actual) {
  if (existsSync(record)) {
    const diff = spawnSync('git', ['diff', '--no-index', '--', record, '-'], { input: actual, encoding: 'utf8' });
    process.stdout.write(diff.status === 1 ? diff.stdout : actual);
  } else process.stdout.write(actual);
  console.error('The public API changed. If you intended the change, run pnpm api:write and commit ' + record + '.');
  process.exitCode = 1;
}

const guide =
  (existsSync('docs/public-types.md') ? readFileSync('docs/public-types.md', 'utf8') : '')
    .split('## Public exports')[1]
    ?.split('\n## ')[0] ?? '';
const documented = new Set<string>();
const names = (cell: string) => [...cell.matchAll(/`([^`]+)`/gu)].map((match: readonly string[]) => match[1] ?? '');
for (const row of guide.split('\n')) {
  if (!row.startsWith('|')) continue;
  const [, symbols = '', paths = ''] = row.split('|');
  for (const path of names(paths)) {
    for (const symbol of names(symbols)) documented.add(path + ' ' + symbol);
  }
}
for (const missing of exported.difference(documented)) console.error('Missing in docs/public-types.md: ' + missing);
for (const stale of documented.difference(exported)) console.error('No longer exported: ' + stale);
if (exported.symmetricDifference(documented).size > 0) process.exitCode = 1;
if (process.exitCode === 1) console.error('Update docs/public-types.md and check whether the playground needs the same change.');
