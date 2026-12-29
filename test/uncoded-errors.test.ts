import { readdirSync, readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import {
  isBinaryExpression,
  isCallExpression,
  isIdentifier,
  isNewExpression,
  isPropertyAccessExpression,
  isStringLiteral,
  type Node,
} from 'typescript/ast';
import { API } from 'typescript/sync';
import { expect, test } from 'vitest';

const source = new URL('../src/', import.meta.url);

// These files throw plain errors on purpose. docs/errors.md describes the contract of the codec.
const exempt = new Map([
  ['wireCodec.ts', 'The codec is a separate contract, and the client wraps the errors it passes on.'],
  ['will.ts', 'captureWill in src/transportCore.ts wraps every one of them with ERR_MQTT_INVALID_ARGUMENT.'],
]);

// Every other plain error, by the start of its message. One belongs here only when it stands for a value from outside
// the client that is not an Error, or when no caller of a client can receive it.
const plain: Readonly<Record<string, readonly string[]>> = {
  // The guard of an entry point that a browser must not load. It throws before a client exists.
  'browserRoot.ts': ['Import "durable-mqtt/browser" in browser code'],
  // The caller's signal made AbortSignal.any throw something other than an Error. The error does not keep that value.
  'outboundQosOne.ts': ['Unable to observe publish cancellation'],
  // The worker reports damaged rows to sessionFile.ts, which wraps them with ERR_MQTT_SESSION_STORE.
  'outboxStore.ts': ['Invalid MQTT outbox data'],
  // A wrong allocator or a call after the end is a mistake in src/. The last one holds the value that a callback threw.
  'packetFramer.ts': [
    'MQTT decoder has ended',
    'MQTT packet allocator returned the wrong size',
    'MQTT decoder has ended',
    'MQTT decode failed',
  ],
  // Two wrong calls inside src/, two values that a callback threw, and the reason for a stopped decoder that nobody reads.
  'packetInput.ts': [
    'MQTT packet input already registered',
    'MQTT packet input has retired',
    'MQTT input failed',
    'MQTT input completion failed',
    'MQTT packet decoder detached from core',
  ],
  // The value that a handler or the store of a session state threw.
  'portable.ts': ['MQTT inbound delivery failed', 'MQTT session state failed'],
  // The client claims every stored identifier before it takes a new one.
  'sessionState.ts': ['MQTT session state already stores Packet Identifier '],
};

const builtIn = /^(?:Aggregate|Eval|Range|Reference|Suppressed|Syntax|Type|URI)?Error$/u;

test('src/ creates no error without a code outside the list', () => {
  using api = new API({ runExternalCode: false });
  const plainErrors = (name: string, text: string): string[] => {
    using lease = api.createSourceFile(name, text);
    const messages: string[] = [];
    const pending: Node[] = [lease.sourceFile];
    for (let node = pending.pop(); node !== undefined; node = pending.pop()) {
      pending.push(...[...node.childrenIter()].reverse());
      if (!isNewExpression(node) && !isCallExpression(node)) continue;
      const created = isPropertyAccessExpression(node.expression) ? node.expression.name : node.expression;
      if (!isIdentifier(created) || !builtIn.test(created.text)) continue;
      const first = node.arguments?.[0];
      const message = first !== undefined && isBinaryExpression(first) ? first.left : first;
      messages.push(
        message !== undefined && isStringLiteral(message) ? message.text : 'A message that does not start with a string literal',
      );
    }
    return messages;
  };
  const sample = "// new Error('a')\nthrow Error('b'); throw new globalThis.TypeError ('c'); f('new Error()', new URIError(d));";
  expect(plainErrors('sample.ts', sample)).toEqual(['b', 'c', 'A message that does not start with a string literal']);

  const found: Record<string, string[]> = {};
  for (const name of readdirSync(source, { recursive: true, encoding: 'utf8' }).sort()) {
    const file = name.replaceAll('\\', '/');
    if (!file.endsWith('.ts') || exempt.has(file)) continue;
    const path = fileURLToPath(new URL(file, source));
    const messages = plainErrors(path, readFileSync(path, 'utf8'));
    if (messages.length > 0) found[file] = messages;
  }
  expect(found, 'Use MqttError with a code from docs/errors.md').toEqual(plain);
});
