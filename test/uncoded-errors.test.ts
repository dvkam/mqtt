import { readdirSync, readFileSync } from 'node:fs';
import { expect, test } from 'vitest';

const source = new URL('../src/', import.meta.url);

// These files throw plain errors on purpose. docs/errors.md describes the contract of the codec.
const exempt = new Map([
  ['wireCodec.ts', 'The codec is a separate contract, and the client wraps the errors it passes on.'],
  ['journalFormat.ts', 'No entry point exports the journal yet.'],
  ['will.ts', 'captureWill in src/transportCore.ts wraps every one of them with ERR_MQTT_INVALID_ARGUMENT.'],
]);

// Every other plain error, by the start of its message. One belongs here only when it carries a value from outside the
// client as its cause, or when no caller of a client can receive it.
const plain: Readonly<Record<string, readonly string[]>> = {
  // The guard of an entry point that a browser must not load. It throws before a client exists.
  'browserRoot.ts': ['Import "mqtt/browser" in browser code'],
  // The reason that AbortSignal.any threw, when it is not an Error.
  'outboundQosOne.ts': ['Unable to observe publish cancellation'],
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

function plainErrors(text: string): string[] {
  const messages: string[] = [];
  for (const [, message] of text.matchAll(/\bnew (?:Range|Type|Aggregate)?Error\((?:\s*'([^']*)')?/gu))
    messages.push(message ?? 'A message that is not a string literal');
  return messages;
}

test('src/ creates no error without a code outside the list', () => {
  const found: Record<string, string[]> = {};
  for (const name of readdirSync(source, { recursive: true, encoding: 'utf8' }).sort()) {
    const file = name.replaceAll('\\', '/');
    if (!file.endsWith('.ts') || exempt.has(file)) continue;
    const messages = plainErrors(readFileSync(new URL(file, source), 'utf8'));
    if (messages.length > 0) found[file] = messages;
  }
  expect(found, 'Use MqttError with a code from docs/errors.md').toEqual(plain);
});
