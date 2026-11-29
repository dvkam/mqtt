import assert from 'node:assert/strict';
import { createTcpClient } from 'mqtt';
import { createWebSocketClient } from 'mqtt/ws';
import { checkWills } from './will-scenario.mjs';

const url = process.env['MQTT_TEST_WS_URL'];
const port = Number(process.env['MQTT_TEST_PORT']);
const transport = url === undefined ? 'TCP' : 'Node WebSocket';
assert.ok(url !== undefined || (Number.isInteger(port) && port > 0), 'Set MQTT_TEST_WS_URL or MQTT_TEST_PORT');
// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. `options` holds an AbortSignal and a Will with byte views, so `Readonly<WillClientOptions>` still fails the rule. The deep read-only type is internal and this file imports only the published package, so the accepted type would be a hand-written copy of the option type.
const notices = await checkWills((options) =>
  url === undefined ? createTcpClient({ ...options, host: '127.0.0.1', port }) : createWebSocketClient({ ...options, url }),
);
assert.deepEqual(notices, ['ci/will/abrupt', 'ci/will/with-will']);
console.log('Packed ' + transport + ' Will notifications passed');
