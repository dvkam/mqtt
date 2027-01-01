import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { relative, resolve, sep } from 'node:path';
import {
  isCallSignatureDeclaration,
  isClassDeclaration,
  isComputedPropertyName,
  isConstructorDeclaration,
  isConstructSignatureDeclaration,
  isExportSpecifier,
  isImportSpecifier,
  isLiteralTypeNode,
  isMethodDeclaration,
  isMethodSignatureDeclaration,
  isPrivateIdentifier,
  isPrivateKeyword,
  isPropertyDeclaration,
  isPropertySignatureDeclaration,
  isSourceFile,
  isTypePredicateNode,
  isVariableDeclaration,
  SyntaxKind,
  type Node,
} from 'typescript/ast';
import { API, ModuleKind, SignatureKind, SymbolFlags, type Symbol as TsSymbol } from 'typescript/sync';

// An editor shows these comments from the published declarations, so the check reads dist and not src. test:types emits
// the declarations there before this check.
const root = resolve('dist');

const manifest: unknown = JSON.parse(readFileSync('package.json', 'utf8'));
assert.ok(manifest !== null && typeof manifest === 'object' && 'exports' in manifest);
const files = new Set<string>();
const targets: unknown[] = [manifest.exports];
for (const target of targets) {
  if (typeof target === 'string') files.add(resolve(target.replace(/\.js$/u, '.d.ts')));
  else if (typeof target === 'object' && target !== null) {
    const nested: unknown[] = Object.values(target);
    targets.push(...nested);
  }
}

using api = new API({ runExternalCode: false });
const program = api.createProgram([...files], { module: ModuleKind.NodeNext, types: ['node'] });
const { checker } = program.getProject();
const symbols: TsSymbol[] = [];
for (const file of files) {
  const module = checker.getSymbolOfSourceFile(file);
  assert.ok(module, 'Missing declaration module ' + file);
  symbols.push(...checker.getExportsOfModule(module));
}
assert.ok(symbols.length > 0);

// The comment of WirePacket explains the fields of every packet. The others select packets from it.
const packetTypes = new Set(['WirePacket', 'AuthPacket', 'ClientPacket', 'BrokerPacket', 'ReceivedPacket']);
const exported: { node: Node; name: string }[] = [];
// Every part of an exported type. The loop over them below picks the members.
const inside: { node: Node; owner: string }[] = [];
const seen = new Set<number>();
for (const symbol of symbols) {
  if (seen.has(symbol.id)) continue;
  seen.add(symbol.id);
  for (const handle of symbol.declarations) {
    if (relative(root, handle.path).startsWith('..' + sep)) continue;
    const node = handle.resolve();
    assert.ok(node, 'Could not resolve ' + symbol.name);
    if (isExportSpecifier(node) || isImportSpecifier(node)) {
      const target = checker.getImmediateAliasedSymbol(symbol);
      assert.ok(target !== undefined && !checker.isUnknownSymbol(target), 'Unresolved alias ' + symbol.name);
      symbols.push(target);
      continue;
    }
    const statement = isVariableDeclaration(node) ? node.parent.parent : node;
    if (!isSourceFile(statement.parent)) continue;
    // Each overload needs its own comment, because an editor shows the comment of the overload that a call selects.
    exported.push({ node: statement, name: symbol.name });
    if (packetTypes.has(symbol.name)) continue;
    const children = [...statement.childrenIter()];
    for (const child of children) {
      // `error is MqttError & { code: Code }` repeats a field that MqttError describes.
      if (isTypePredicateNode(child)) continue;
      children.push(...child.childrenIter());
      inside.push({ node: child, owner: symbol.name });
    }
  }
  const inherits = SymbolFlags.Interface | SymbolFlags.Class | SymbolFlags.TypeAlias;
  if ((symbol.flags & inherits) === 0 || packetTypes.has(symbol.name)) continue;
  // A public type can take members from one that no entry exports, and a caller still uses them.
  const types = [checker.getDeclaredTypeOfSymbol(symbol)];
  for (const type of types) {
    if (type.isUnionType()) types.push(...type.getTypes());
    const properties = checker.getPropertiesOfType(type).flatMap((property) => property.declarations);
    const signatures = [SignatureKind.Call, SignatureKind.Construct].flatMap((kind) =>
      checker.getSignaturesOfType(type, kind).map((signature) => signature.declaration),
    );
    for (const handle of [...properties, ...signatures]) {
      if (handle === undefined || relative(root, handle.path).startsWith('..' + sep)) continue;
      const node = handle.resolve();
      assert.ok(node, 'Could not resolve a member of ' + symbol.name);
      inside.push({ node, owner: symbol.name });
    }
  }
}

// A name that selects the variant of a union, and `qos`, which means the same everywhere.
const plainNames = new Set(['cmd', 'kind', 'qos']);
const checked = [...exported];
for (const { node, owner } of inside) {
  const parts = [...node.childrenIter()];
  if (isClassDeclaration(node.parent) && (parts.some(isPrivateKeyword) || parts.some(isPrivateIdentifier))) continue;
  if (isCallSignatureDeclaration(node)) checked.push({ node, name: owner + '()' });
  else if (isConstructorDeclaration(node) || isConstructSignatureDeclaration(node)) {
    checked.push({ node, name: owner + '.constructor' });
  } else if (isMethodSignatureDeclaration(node) || isMethodDeclaration(node)) {
    checked.push({ node, name: owner + '.' + node.name.getText() });
  } else if (isPropertySignatureDeclaration(node) || isPropertyDeclaration(node)) {
    const { name, type } = node;
    // A brand has a symbol as its name, and no caller can write it.
    if (isComputedPropertyName(name) || plainNames.has(name.getText())) continue;
    // One literal value or `never` says everything.
    if (type && (isLiteralTypeNode(type) || type.kind === SyntaxKind.NeverKeyword)) continue;
    checked.push({ node, name: owner + '.' + name.getText() });
  }
}

const missing = new Set<string>();
for (const { node, name } of checked) {
  const source = node.getSourceFile();
  // A line comment, such as the reason of a suppression, can stand between the description and the declaration.
  if (/\/\*\*[\s*]*[^\s*/][\s\S]*?\*\/\s*(?:\/\/[^\n]*\s*)*$/u.test(source.text.slice(node.getFullStart(), node.getStart())))
    continue;
  const line = source.text.slice(0, node.getStart()).split('\n').length;
  const file = relative(process.cwd(), source.fileName).split(sep).join('/');
  missing.add(`${file}:${String(line)} ${name} has no description`);
}

for (const line of [...missing].sort()) console.error(line);
if (missing.size > 0) {
  console.error('Write a comment above each of these in src. An editor shows it to everyone who uses the package.');
  process.exitCode = 1;
}
