import { Buffer } from 'buffer';
import { codecs } from './codecs.mjs';
import { auth, expected, invalid, vectors } from '../../test/experiments/codec-vectors.ts';

function input(codec, hex) {
  return codec.bytes.from(Buffer.from(hex, 'hex'));
}

// Compare Buffer and Uint8Array by content, and ignore the insertion order of object fields but never of arrays.
function canonical(value) {
  if (value instanceof Uint8Array) return [...value];
  if (Array.isArray(value)) return value.map(canonical);
  if (value !== null && typeof value === 'object')
    return Object.fromEntries(
      Object.keys(value)
        .sort()
        .map((key) => [key, canonical(value[key])]),
    );
  return value;
}

function equal(left, right) {
  return JSON.stringify(canonical(left)) === JSON.stringify(canonical(right));
}

function check(condition, message) {
  if (!condition) throw new Error(message);
}

// A parser that handles both directions needs a caller to supply the sender. These are the rules for the fixtures only.
function allowed(packet, sender) {
  if (packet.cmd === 'pingreq' || (packet.cmd === 'disconnect' && packet.reasonCode === 4)) return sender === 'client';
  if (packet.cmd === 'pingresp' || packet.subscriptionIdentifiers !== undefined) return sender === 'broker';
  return true;
}

const permitted = {
  pingreq: ['client'],
  pingresp: ['broker'],
  disconnectWill: ['client'],
  identifiers: ['broker'],
};

function observe(codec, name, bytes, fragmented) {
  const push = codec.decoder();
  let packet;
  try {
    if (fragmented) {
      for (let i = 0; i < bytes.length; i++) {
        packet = push(bytes.subarray(i, i + 1));
        if (packet !== undefined && i + 1 !== bytes.length) return 'early';
      }
    } else packet = push(bytes);
  } catch {
    return 'rejected';
  }
  if (packet === undefined) return 'pending';
  if (!(name in expected)) return 'returned';
  const adapted = codec.adapt(packet);
  const from = ['client', 'broker'].filter((sender) => allowed(adapted, sender));
  check(equal(from, permitted[name] ?? ['client', 'broker']), 'Wrong direction for ' + name);
  return { result: equal(adapted, expected[name]) ? 'exact' : canonical(adapted), from };
}

function ownership(codec, fragmented) {
  const bytes = input(codec, vectors.correlation);
  const push = codec.decoder();
  if (fragmented) check(push(bytes.subarray(0, 5)) === undefined, 'Early PUBLISH');
  const packet = codec.adapt(push(fragmented ? bytes.subarray(5) : bytes));
  check(equal(packet, expected.correlation), 'Incorrect PUBLISH before mutation');
  bytes.fill(0);
  return { payloadAliasesInput: packet.payload[0] === 0, correlationAliasesInput: packet.correlationData[0] === 0 };
}

function capped(codec, bytes) {
  const push = codec.decoder(130);
  try {
    return push(bytes) === undefined ? 'pending' : 'returned';
  } catch {
    return 'rejected';
  }
}

function inspectWrites(codec, name) {
  const bytes = input(codec, vectors[name]);
  const packet = codec.decoder()(bytes);
  check(equal(codec.encode(packet), bytes), name + ' encoded differently');
  if (!codec.write) return 1;
  const chunks = [];
  codec.write(packet, {
    write(chunk) {
      chunks.push(Buffer.from(chunk));
      return true;
    },
  });
  check(equal(Buffer.concat(chunks), bytes), name + ' streamed differently');
  return chunks.length;
}

export function inspect() {
  const report = {};
  for (const [label, codec] of Object.entries(codecs)) {
    const results = {};
    for (const [name, hex] of Object.entries({ ...vectors, ...invalid, auth })) {
      const whole = observe(codec, name, input(codec, hex), false);
      if (!codec.contiguous) {
        const fragmented = observe(codec, name, input(codec, hex), true);
        check(equal(whole, fragmented), label + ' differs by fragmentation on ' + name);
      }
      if (label === 'portable') {
        check(name in expected ? whole.result === 'exact' : whole === 'rejected', 'Unexpected result for ' + name);
      }
      results[name] = whole;
    }
    const ordered = input(codec, vectors.interleaved);
    const large = input(codec, vectors.publish);
    report[label] = {
      results,
      header: codec.contiguous ? null : capped(codec, large.subarray(0, 3)),
      complete: capped(codec, large),
      whole: ownership(codec, false),
      split: codec.contiguous ? null : ownership(codec, true),
      orderedRoundTrip: equal(codec.encode(codec.decoder()(ordered)), ordered),
      writes: [inspectWrites(codec, 'publish'), inspectWrites(codec, 'correlation')],
    };
  }
  return report;
}

export function cases() {
  const rows = [];
  for (const name of ['publish', 'correlation', 'interleaved']) {
    for (const [label, codec] of Object.entries(codecs)) {
      for (const task of ['decode', 'split', 'adapt', 'encode', 'stream']) {
        // Two decoders lose the first value, so encoding their result would measure a different packet.
        if (name === 'interleaved' && (task === 'encode' || task === 'stream')) continue;
        if ((task === 'split' && codec.contiguous) || (task === 'stream' && !codec.write)) continue;
        rows.push({ name, label, task });
      }
    }
  }
  return rows;
}

function operation({ name, label, task }) {
  const codec = codecs[label];
  const bytes = input(codec, vectors[name]);
  const push = codec.decoder();
  const raw = push(bytes);
  const wanted =
    name === 'interleaved' && (label === 'mqttPacket' || label === 'u8')
      ? {
          ...expected.interleaved,
          userProperties: [
            ['k', 'v'],
            ['x', 'a'],
          ],
        }
      : expected[name];
  check(equal(codec.adapt(raw), wanted), label + ' changed ' + name);
  if (task === 'decode') return () => push(bytes);
  if (task === 'adapt') return () => codec.adapt(raw);
  if (task === 'encode') return () => codec.encode(raw);
  if (task === 'split') {
    const first = bytes.subarray(0, 2);
    const rest = bytes.subarray(2);
    return () => {
      push(first);
      return push(rest);
    };
  }
  // The sink consumes chunks without concatenation or network I/O.
  let size = 0;
  const sink = {
    write(chunk) {
      size += typeof chunk === 'string' ? Buffer.byteLength(chunk) : chunk.length;
      return true;
    },
  };
  return () => {
    size = 0;
    codec.write(raw, sink);
    return size;
  };
}

// Make results escape in both runtimes without retaining the entire timed batch.
const recent = new Array(64);
const operations = [];
export function prepare({ row, index }) {
  operations[index] = operation(row);
  batch({ index, duration: 200, minimum: 10000 });
}

export function batch({ index, duration = 0, minimum = 0 }) {
  const run = operations[index];
  const start = performance.now();
  let elapsed;
  let count = 0;
  // Read the clock between blocks so the fastest adapters spend little time checking it.
  do {
    const end = duration === 0 ? minimum : count + 512;
    for (; count < end; count++) recent[count % 64] = run();
    elapsed = performance.now() - start;
  } while (count < minimum || elapsed < duration);
  check(recent[0] !== undefined, 'Missing result');
  return { count, elapsed };
}

// Separate frames model a caller that releases each input after decoding. Using one shared wire buffer would
// make every borrowed payload keep the same backing store alive.
let retained;
export function hold({ label, name, count }) {
  if (count === 0) {
    retained = undefined;
    return;
  }
  const codec = codecs[label];
  const bytes = input(codec, vectors[name]);
  const push = codec.decoder();
  retained = Array.from({ length: count }, () => codec.adapt(push(codec.bytes.from(bytes))));
  check(
    retained.every((packet) => packet.cmd === 'publish'),
    'Missing retained publication',
  );
}
