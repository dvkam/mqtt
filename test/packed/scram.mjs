import assert from 'node:assert/strict';
import { createReconnectingClient, createTcpClient } from 'durable-mqtt';
import { scram } from 'durable-mqtt/scram';
import { createWebSocketClient } from 'durable-mqtt/ws';

const tcp = { host: '127.0.0.1', port: Number(process.env['MQTT_TEST_PORT']) };
const url = process.env['MQTT_TEST_WS_URL'] ?? '';
const api = process.env['EMQX_API_URL'] ?? '';
const username = 'sensor-7';
const password = 'a pass, with = signs';

/** @param {string} path @param {Readonly<{ method: string, token?: string, body?: Readonly<Record<string, unknown>> }>} request */
async function call(path, { method, token, body }) {
  const response = await fetch(api + path, {
    method,
    headers: { 'content-type': 'application/json', ...(token === undefined ? {} : { authorization: 'Bearer ' + token }) },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  assert.ok(response.ok, `${method} ${path} gave ${response.status}`);
  return response;
}

// The credentials of a new EMQX container, which only this machine can reach.
/** @type {unknown} */
const login = await (await call('/login', { method: 'POST', body: { username: 'admin', password: 'public' } })).json();
assert.ok(typeof login === 'object' && login !== null && 'token' in login && typeof login.token === 'string');
const { token } = login;
const authenticator = '/authentication/' + encodeURIComponent('scram:built_in_database');

for (const hash of /** @type {const} */ (['SHA-256', 'SHA-512'])) {
  const algorithm = hash === 'SHA-256' ? 'sha256' : 'sha512';
  const body = { mechanism: 'scram', backend: 'built_in_database', algorithm, iteration_count: 4096 };
  await call('/authentication', { method: 'POST', token, body });
  try {
    await call(authenticator + '/users', { method: 'POST', token, body: { user_id: username, password } });

    // EMQX draws a new nonce for each login, and some nonces hold the character 0x7f.
    const authentication = scram({ username, password, hash });
    const shared = { clientId: 'packed-scram-' + algorithm, username, authentication };
    for (let round = 0; round < 40; round++) {
      // A busy EMQX refuses an identifier with reason 0x89 while it still removes the last connection of that identifier.
      const options = { ...shared, clientId: `${shared.clientId}-${round}` };
      const session = await (
        round % 2 === 0 ? createTcpClient({ ...tcp, ...options }) : createWebSocketClient({ url, ...options })
      ).connect();
      assert.equal(session.connection.authenticationMethod, 'SCRAM-' + hash);
      await session.disconnect();
    }

    // The credentials are renewed on an open connection, and a new connection logs in again.
    const again = Promise.withResolvers();
    const client = createReconnectingClient(
      createTcpClient,
      { ...tcp, ...shared },
      {
        initialDelayMs: 0,
        maxAttempts: 5,
        onReconnect(event) {
          if (event.kind === 'connected' && event.generation === 2) again.resolve(undefined);
          if (event.kind === 'stopped') again.reject(event.error);
        },
      },
    );
    const session = await client.session();
    await session.reauthenticate();
    assert.equal((await session.publish('packed/scram', 'x', { qos: 1 })).reasonCode, 0x10);
    await call('/clients/' + shared.clientId, { method: 'DELETE', token });
    await again.promise;
    await client.disconnect();

    const refused = { code: 'ERR_MQTT_REFUSED', reasonCode: 0x87 };
    for (const wrong of [
      { username, password: 'wrong', hash },
      { username: 'nobody', password, hash },
    ])
      await assert.rejects(
        createTcpClient({ ...tcp, clientId: shared.clientId + '-wrong', authentication: scram(wrong) }).connect(),
        refused,
      );
  } finally {
    await call(authenticator, { method: 'DELETE', token });
  }
}
console.log('Packed clients logged in to EMQX with SCRAM-SHA-256 and SCRAM-SHA-512 over TCP and WebSocket, and renewed the login');
