import { inspect } from 'node:util';
import { expect, test, vi } from 'vitest';
import { createBrowserClient } from '../src/browser.js';
import { createTcpClient, createTransportClient as nodeClient } from '../src/index.js';
import { createReconnectingClient, createTransportClient, type ByteClientOptions } from '../src/portableClient.js';
import type { ReadonlyDeep } from '../src/util/bytes.js';
import { createWebSocketClient } from '../src/ws.js';
import { broker } from './experiments/scripted-broker.js';

const unsupported = (field: string) => ({
  code: 'ERR_MQTT_INVALID_ARGUMENT',
  fatal: false,
  message: `Unknown MQTT client option "${field}"`,
});

test.each(['authenticationMethod', 'authenticationData'])('rejects %s before opening any transport', async (field) => {
  const opening = vi.fn<() => never>(() => {
    throw new Error('Started opening the transport');
  });
  const transport = { name: 'probe', open: opening };
  // Only the openers read the endpoint. A failed check must never leave the test process.
  const options = {
    clientId: 'auth',
    [field]: field === 'authenticationMethod' ? '' : new Uint8Array(),
    get host(): string {
      return opening();
    },
    get url(): string {
      return opening();
    },
  };
  for (const factory of [
    createTcpClient(options),
    createWebSocketClient(options),
    createBrowserClient(options),
    nodeClient(transport, options),
    createTransportClient(transport, options),
  ]) {
    const attempt = factory.connect();
    expect(factory.connect()).toBe(attempt);
    await expect(attempt).rejects.toMatchObject(unsupported(field));
  }
  expect(opening).not.toHaveBeenCalled();
});

test('a configuration with undefined authentication options connects normally', async () => {
  const peer = broker();
  const configuration = { authenticationMethod: undefined, authenticationData: undefined };
  const session = await createTransportClient(peer.transport, { clientId: 'auth', ...configuration }).connect();
  await session.disconnect();
  expect(peer.connections).toHaveLength(1);
});

test('a reconnecting client stops before opening when authentication data is set', async () => {
  const peer = broker();
  const onReconnect = vi.fn<(event: unknown) => void>();
  const credentials = { clientId: 'auth', authenticationData: Buffer.from('unused-secret') };
  const client = createReconnectingClient(
    (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
    credentials,
    { onReconnect },
  );
  const error = unsupported('authenticationData');
  await expect(client.session()).rejects.toMatchObject(error);
  expect(peer.connections).toHaveLength(0);
  expect(onReconnect.mock.calls).toMatchObject([[{ kind: 'stopped', reason: 'fatal', error }]]);
  const trace = inspect(onReconnect.mock.calls, { depth: null }) + JSON.stringify(onReconnect.mock.calls);
  expect(trace.includes('unused-secret')).toBe(false);
  expect(trace.includes(JSON.stringify([...credentials.authenticationData]))).toBe(false);
});

test.each([0x9c, 0x9d])('credentials stay private through a failed CONNECT, a retry and redirect %i', async (reasonCode) => {
  vi.useFakeTimers();
  const logs = (['log', 'info', 'debug', 'warn', 'error', 'trace'] as const).map((method) =>
    vi.spyOn(console, method).mockImplementation(() => {}),
  );
  try {
    const username = 'synthetic-user';
    const password = 'synthetic-password';
    const onDiagnostic = vi.fn<(event: unknown) => void>();
    const onSessionEnd = vi.fn<(event: unknown) => void>();
    const onReconnect = vi.fn<(event: unknown) => void>();
    const peer = broker({ connack: (attempt) => (attempt === 1 ? 0x88 : undefined) });
    const client = createReconnectingClient(
      (options: ReadonlyDeep<ByteClientOptions>) => createTransportClient(peer.transport, options),
      { clientId: 'auth', username, password, onDiagnostic, onSessionEnd },
      { random: () => 0, onReconnect },
    );
    const failure = client.session().catch((reason: unknown) => reason);
    await vi.advanceTimersByTimeAsync(500);
    const serverReference = 'other.example:8883';
    peer.connections[1]?.deliver({ cmd: 'connack', sessionPresent: false, reasonCode, serverReference });
    const error = await failure;
    await vi.advanceTimersByTimeAsync(60_000);
    expect(error).toMatchObject({ code: 'ERR_MQTT_REFUSED', reasonCode, serverReference });
    expect(peer.connections).toHaveLength(2);
    for (const { packets } of peer.connections) {
      const [packet] = packets;
      expect(
        packet?.cmd === 'connect' && packet.username === username && Buffer.from(packet.password ?? []).toString() === password,
      ).toBe(true);
    }
    expect(onSessionEnd).toHaveBeenCalledTimes(2);
    expect(onReconnect.mock.calls).toMatchObject([[{ kind: 'retrying' }], [{ kind: 'stopped', reason: 'refused' }]]);
    expect(onDiagnostic).toHaveBeenCalledWith({ kind: 'packet', direction: 'outbound', command: 'connect' });
    for (const log of logs) expect(log).not.toHaveBeenCalled();
    // JSON leaves out an Error's message and stack. Inspect those as well as the enumerable fields.
    const reports = [error, onSessionEnd.mock.calls, onReconnect.mock.calls, onDiagnostic.mock.calls];
    const trace = inspect(reports, { depth: null, showHidden: true }) + JSON.stringify(reports);
    for (const value of [
      username,
      password,
      JSON.stringify(new TextEncoder().encode(password)),
      JSON.stringify([...Buffer.from(password)]),
    ])
      expect(trace.includes(value)).toBe(false);
  } finally {
    for (const log of logs) log.mockRestore();
    vi.useRealTimers();
  }
});
