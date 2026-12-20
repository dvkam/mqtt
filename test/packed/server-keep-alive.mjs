import assert from 'node:assert/strict';
import { EventEmitter, once } from 'node:events';
import { createServer } from 'node:net';
import { setTimeout as delay } from 'node:timers/promises';
import { createTcpClient } from 'mqtt';

/**
 * Run one TCP Keep Alive scenario against a scripted peer.
 *
 * @param {Readonly<{
 *   keepAlive?: number;
 *   expectedConnectKeepAlive: number;
 *   connack: readonly number[];
 *   expectedEffectiveKeepAlive: number;
 *   expectPing: boolean;
 *   waitMs?: number;
 * }>} scenario
 */
async function runScenario(scenario) {
  const peer = new EventEmitter();
  /** @type {import('node:net').Socket | undefined} */
  let connection;
  /** @type {number[]} */
  const commands = [];

  // oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. This code calls `end` and `write` on `socket`, which is how it answers or ends the connection it scripts. The rule accepts only a read-only type, and that would be false for this parameter.
  const server = createServer((socket) => {
    connection = socket;
    let buffered = Buffer.alloc(0);
    socket.on('error', (/** @type {Readonly<Error>} */ error) => {
      peer.emit('error', error);
    });
    socket.on('data', (/** @type {string | Readonly<Buffer<Readonly<ArrayBufferLike>>>} */ chunk) => {
      assert.ok(Buffer.isBuffer(chunk));
      buffered = Buffer.concat([buffered, chunk]);
      while (buffered.length >= 2) {
        const header = buffered.readUInt8(0);
        const remaining = buffered.readUInt8(1);
        assert.ok(remaining < 128, 'The test peer handles short control packets');
        const end = remaining + 2;
        if (buffered.length < end) return;
        const packet = buffered.subarray(0, end);
        buffered = buffered.subarray(end);
        commands.push(header);
        if (header === 0x10) {
          assert.equal(packet.readUInt16BE(10), scenario.expectedConnectKeepAlive);
          socket.write(Uint8Array.from(scenario.connack));
        } else if (header === 0xc0) {
          assert.equal(remaining, 0);
          socket.write(Uint8Array.of(0xd0, 0));
          peer.emit('ping');
        } else if (header === 0xe0) {
          socket.end();
          peer.emit('disconnect');
        } else throw new Error('Unexpected MQTT control packet');
      }
    });
  });

  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const address = server.address();
  assert.ok(address !== null && typeof address !== 'string');
  const signal = AbortSignal.timeout(4000);
  try {
    const connecting = createTcpClient({
      host: '127.0.0.1',
      port: address.port,
      clientId: 'packed-keep-alive',
      keepAlive: scenario.keepAlive,
      signal,
    }).connect();
    const client = scenario.expectPing ? (await Promise.all([connecting, once(peer, 'ping', { signal })]))[0] : await connecting;
    assert.equal(client.connection.serverKeepAlive, scenario.expectedEffectiveKeepAlive);
    if (scenario.waitMs !== undefined) await delay(scenario.waitMs, undefined, { signal });
    await Promise.all([once(peer, 'disconnect', { signal }), client.disconnect()]);
    assert.deepEqual(commands, scenario.expectPing ? [0x10, 0xc0, 0xe0] : [0x10, 0xe0]);
  } finally {
    connection?.destroy();
    server.close();
  }
}

await runScenario({
  expectedConnectKeepAlive: 0,
  connack: [0x20, 6, 0, 0, 3, 0x13, 0, 1],
  expectedEffectiveKeepAlive: 1,
  expectPing: true,
});
await runScenario({
  keepAlive: 1,
  expectedConnectKeepAlive: 1,
  connack: [0x20, 3, 0, 0, 0],
  expectedEffectiveKeepAlive: 1,
  expectPing: true,
});
await runScenario({
  keepAlive: 1,
  expectedConnectKeepAlive: 1,
  connack: [0x20, 6, 0, 0, 3, 0x13, 0, 0],
  expectedEffectiveKeepAlive: 0,
  expectPing: false,
  waitMs: 1300,
});
console.log('Packed TCP client passed negotiated Keep Alive checks');
