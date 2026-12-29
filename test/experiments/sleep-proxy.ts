import assert from 'node:assert/strict';
import { once } from 'node:events';
import { writeFileSync } from 'node:fs';
import { connect, createServer } from 'node:net';
import type { Duplex } from 'node:stream';
import { WebSocketServer, createWebSocketStream } from 'ws';
import { createTcpClient, type ReadonlyBytes } from 'durable-mqtt';

function log(...fields: readonly unknown[]): void {
  console.log(JSON.stringify([Date.now(), ...fields]));
}

const host = '127.0.0.1';
const port = Number(process.argv[2]);
const observer = await createTcpClient({
  host,
  port,
  clientId: 'observer',
  onMessage({ topic, payload }) {
    log(topic, 'received', payload.toString());
  },
}).connect();
await observer.subscribe('lab/#', { qos: 1 });

const idle = ['plain', 'watch', 'mqtt', 'silent-plain', 'silent-watch', 'silent-mqtt'];
const cases = {
  short: ['live'],
  long: idle,
  defaults: idle,
  pending: ['publish', 'handler', 'retry', 'opening'],
  outage: ['offline'],
};
const ports: Record<string, Record<string, number>> = {};
for (const [phase, names] of Object.entries(cases)) {
  for (const role of ['node', 'file', 'box', 'page']) {
    const ids: Record<string, number> = {};
    ports[phase + role] = ids;
    for (const name of names) {
      if (name.endsWith('mqtt') && role === 'box') continue;
      const id = role + '-' + name;
      let count = 0;
      function accept(peer: Duplex): void {
        const first = ++count === 1;
        log(id, 'socket', count);
        peer.on('error', () => {
          peer.destroy();
        });
        if (first && name === 'retry') {
          peer.destroy();
          return;
        }
        if (first && name === 'opening') {
          peer.on('data', () => {
            log(id, 'waiting for CONNACK');
          });
          return;
        }
        const upstream = connect(port, host);
        upstream.on('error', () => {
          upstream.destroy();
        });
        upstream.on('close', () => {
          log(id, 'broker closed');
          if (!(first && name.startsWith('silent-'))) peer.end();
        });
        peer.on('close', () => {
          upstream.destroy();
        });
        peer.on('data', (data: ReadonlyBytes) => {
          if (!upstream.destroyed) upstream.write(data);
        });
        // These connections send CONNECT and wait for CONNACK before sending one QoS 1 publication.
        let withholding = false;
        upstream.on('data', (data) => {
          if (first && ['publish', 'offline'].includes(name) && data[0] === 0x40) {
            withholding = true;
            log(id, 'withheld PUBACK');
          }
          if (!withholding && !peer.destroyed) peer.write(data);
        });
      }
      const server = role === 'page' ? new WebSocketServer({ host, port: 0 }) : createServer();
      if (server instanceof WebSocketServer) {
        server.on('connection', (ws) => {
          accept(createWebSocketStream(ws));
        });
      } else {
        server.on('connection', accept);
        server.listen(0, host);
      }
      await once(server, 'listening');
      const address = server.address();
      assert.ok(address !== null && typeof address !== 'string');
      ids[name] = address.port;
    }
  }
}
writeFileSync('routes.json', JSON.stringify(ports));
