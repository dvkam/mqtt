import assert from 'node:assert/strict';
import { once } from 'node:events';
import { cpSync, mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { createServer } from 'node:http';
import { resolve } from 'node:path';
import { chromium } from 'playwright';
import { build } from 'vite';
import { WebSocketServer } from 'ws';

// Compares the browser client over WebSocket with a transport over WebSocketStream in Chromium: how scripted failures
// end, echoes through a broker, and what a server can send to a page that takes nothing. The argument is a directory
// with the package installed. MQTT_TEST_WS_URL names the WebSocket listener of the broker.
const [, , consumer] = process.argv;
const broker = process.env['MQTT_TEST_WS_URL'];
assert.ok(consumer !== undefined && broker !== undefined, 'Expected a consumer directory and MQTT_TEST_WS_URL');
const rounds = Number(process.env['MQTT_TEST_ROUNDS'] ?? 5);
const count = Number(process.env['MQTT_TEST_ITERATIONS'] ?? 8000);
const stallMs = 1500;
const kinds = ['WebSocket', 'WebSocketStream'] as const;
const connack = Uint8Array.of(0x20, 3, 0, 0, 0);
const frame = new Uint8Array(65_536);

const work = mkdtempSync(resolve(consumer, '.mqtt-stream-bench-'));
let code = '';
try {
  mkdirSync(resolve(work, 'experiments'));
  for (const name of ['websocket-stream.ts', 'latencies.ts'])
    cpSync(new URL('../experiments/' + name, import.meta.url), resolve(work, 'experiments', name));
  const entry = resolve(work, 'experiments/websocket-stream.ts');
  const result = await build({
    root: work,
    configFile: false,
    logLevel: 'silent',
    build: { write: false, minify: false, lib: { entry, formats: ['es'] } },
  });
  const [output] = Array.isArray(result) ? result : [result];
  assert.ok('output' in output);
  ({ code } = output.output[0]);
} finally {
  rmSync(work, { recursive: true });
}

/** The bytes of each flood that ws handed to the operating system within `stallMs` of the connection. */
const floods: number[] = [];
const scripts = new WebSocketServer({
  host: '127.0.0.1',
  port: 0,
  perMessageDeflate: false,
  handleProtocols: (_protocols: unknown, request: Readonly<{ url?: string }>) => (request.url === '/plain' ? false : 'mqtt'),
  verifyClient(info: Readonly<{ req: Readonly<{ url?: string }> }>, answer: (accept: boolean) => void) {
    if (info.req.url !== '/silent') answer(info.req.url !== '/refuse');
  },
});
await once(scripts, 'listening');
// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The script sends on `socket` and closes it, so the read-only type that the rule accepts would be false.
scripts.on('connection', (socket, { url }: Readonly<{ url?: string }>) => {
  if (url === '/flood') {
    const flood = floods.push(0) - 1;
    const deadline = performance.now() + stallMs;
    const send = (): void => {
      socket.send(frame, (error?: Readonly<Error>) => {
        if (error || performance.now() > deadline) return;
        floods[flood] = (floods[flood] ?? 0) + frame.byteLength;
        send();
      });
    };
    send();
    return;
  }
  socket.once('message', () => {
    if (url === '/split') for (const byte of connack) socket.send(Uint8Array.of(byte));
    else socket.send(connack);
    if (url === '/text') socket.send('text');
    if (url === '/large') socket.send(new Uint8Array(2 * 1_048_576 + 1));
    if (url === '/pause') socket.pause();
    if (url === '/drop')
      setTimeout(() => {
        socket.terminate();
      }, 50);
    if (url === '/close')
      setTimeout(() => {
        socket.close();
      }, 50);
  });
});
const address = scripts.address();
assert.ok(typeof address === 'object' && address !== null);
const server = `ws://127.0.0.1:${String(address.port)}`;

// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The listener writes `response`, so the read-only type that the rule accepts would be false.
const pages = createServer(({ url }: Readonly<{ url?: string }>, response) => {
  // An isolated page gets timers with a finer resolution.
  response.setHeader('Cross-Origin-Opener-Policy', 'same-origin');
  response.setHeader('Cross-Origin-Embedder-Policy', 'require-corp');
  if (url === '/websocket-stream.js') response.writeHead(200, { 'Content-Type': 'text/javascript' }).end(code);
  else response.writeHead(200, { 'Content-Type': 'text/html' }).end('<!doctype html>');
});
pages.listen(0, '127.0.0.1');
await once(pages, 'listening');
const pageAddress = pages.address();
assert.ok(typeof pageAddress === 'object' && pageAddress !== null);
const origin = `http://127.0.0.1:${String(pageAddress.port)}`;

const browser = await chromium.launch();
console.log(JSON.stringify({ engine: 'chromium', version: browser.version() }));
const page = await browser.newPage();
await page.goto(origin);
const cases = [];
for (const kind of kinds) {
  cases.push(
    await page.evaluate(
      async (input: Readonly<{ kind: (typeof kinds)[number]; server: string }>) =>
        (await import('/websocket-stream.js')).protocolCases(input.kind, input.server),
      { kind, server },
    ),
  );
}
console.log(JSON.stringify({ cases }));
for (let round = 0; round < rounds; round++) {
  for (const kind of round % 2 === 0 ? kinds : [...kinds].reverse()) {
    for (const qos of [0, 1] as const) {
      const echo = await page.evaluate(
        async (input: Readonly<{ kind: (typeof kinds)[number]; url: string; qos: 0 | 1; count: number }>) =>
          (await import('/websocket-stream.js')).measureEcho(input.kind, input.url, input.qos, input.count),
        { kind, url: broker, qos, count },
      );
      console.log(JSON.stringify({ round, ...echo }));
    }
    for (const isBusy of [false, true]) {
      await page.evaluate(
        async (input: Readonly<{ kind: (typeof kinds)[number]; url: string; milliseconds: number; isBusy: boolean }>) =>
          (await import('/websocket-stream.js')).stall(input.kind, input.url, input.milliseconds, input.isBusy),
        { kind, url: server + '/flood', milliseconds: stallMs + 200, isBusy },
      );
      console.log(JSON.stringify({ round, kind, isBusy, stallMs, floodBytes: floods.at(-1) }));
    }
  }
}
await browser.close();
pages.close();
scripts.close();
