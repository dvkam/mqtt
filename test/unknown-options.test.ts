import { expect, test, vi } from 'vitest';
import { createBrowserClient } from '../src/browser.js';
import { createReconnectingClient, createTcpClient, createTransportClient, type ByteTransport } from '../src/index.js';
import { checkOptionNames } from '../src/util/knownOptions.js';
import { createWebSocketClient } from '../src/ws.js';

const unknown = (name: string, kind = 'MQTT client') => ({
  code: 'ERR_MQTT_INVALID_ARGUMENT',
  message: `Unknown ${kind} option ${name}`,
});

/** Open nothing, so that a check that passes ends in this error. */
function refusing() {
  const open = vi.fn<ByteTransport['open']>(() => {
    throw new Error('opened');
  });
  return { open, transport: { name: 'probe', open } };
}

const clients = {
  TCP: (extra: object) => createTcpClient({ host: '127.0.0.1', port: 1, clientId: 'unknown', ...extra }),
  WebSocket: (extra: object) => createWebSocketClient({ url: 'ws://127.0.0.1:1', clientId: 'unknown', ...extra }),
  browser: (extra: object) => createBrowserClient({ url: 'ws://127.0.0.1:1', clientId: 'unknown', ...extra }),
  transport: (extra: object) => createTransportClient(refusing().transport, { clientId: 'unknown', ...extra }),
};

test.each(Object.entries(clients))('the %s client names an option that it does not know', async (_kind, create) => {
  await expect(create({ keepalive: 30 }).connect()).rejects.toMatchObject(unknown('keepalive'));
  await expect(create({ constructor: 1 }).connect()).rejects.toMatchObject(unknown('constructor'));
});

test.each([
  ['browser', 'tls', {}],
  ['browser', 'ca', 'certificate'],
  ['browser', 'headers', {}],
  ['TCP', 'url', 'ws://127.0.0.1:1'],
  ['WebSocket', 'host', '127.0.0.1'],
  ['transport', 'host', '127.0.0.1'],
] as const)('the %s client rejects %s, which only another client takes', async (kind, name, value) => {
  await expect(clients[kind]({ [name]: value }).connect()).rejects.toMatchObject(unknown(name));
});

test('the check comes before the transport opens', async () => {
  const { open, transport } = refusing();
  const options = { clientId: 'unknown', reconnectPeriod: 1000 };
  await expect(createTransportClient(transport, options).connect()).rejects.toMatchObject(unknown('reconnectPeriod'));
  expect(open).not.toHaveBeenCalled();
});

test('an unknown name with the value undefined is ignored', async () => {
  const { open, transport } = refusing();
  const options = { clientId: 'unknown', reconnectPeriod: undefined };
  await expect(createTransportClient(transport, options).connect()).rejects.toThrow('opened');
  expect(open).toHaveBeenCalledOnce();
});

test('the two checks with advice of their own still give it', async () => {
  await expect(clients.WebSocket({ ca: 'certificate' }).connect()).rejects.toThrow(/Move WebSocket option ca into tls/u);
  await expect(clients.TCP({ authenticationMethod: 'X' }).connect()).rejects.toThrow(/^Use the authentication option/u);
});

test('the reconnecting client throws for an option that it does not know', () => {
  const create = vi.fn<() => never>();
  const reconnect = { maxAttempts: 3, reconnectPeriod: 1000 };
  expect(() => createReconnectingClient(create, { clientId: 'unknown' }, reconnect)).toThrow(
    expect.objectContaining(unknown('reconnectPeriod', 'reconnect')),
  );
  expect(create).not.toHaveBeenCalled();
});

test('a wrong client option stops the reconnecting client at the first attempt', async () => {
  const { open, transport } = refusing();
  const options = { clientId: 'unknown', keepalive: 30 };
  const client = createReconnectingClient((given: Readonly<typeof options>) => createTransportClient(transport, given), options);
  await expect(client.session()).rejects.toMatchObject(unknown('keepalive'));
  expect(client.status()).toMatchObject({ state: 'stopped' });
  expect(open).not.toHaveBeenCalled();
});

test('the getters and methods of a class count as names', async () => {
  class Config {
    readonly clientId = 'unknown';
    get keepalive(): number {
      return 30;
    }
  }
  class Policy {
    readonly maxAttempts = 3;
    get reconnectPeriod(): number {
      return 1000;
    }
  }
  const { open, transport } = refusing();
  const hidden = Object.defineProperty({ clientId: 'unknown' }, 'keepalive', { value: 30 });
  await expect(createTransportClient(transport, new Config()).connect()).rejects.toMatchObject(unknown('keepalive'));
  await expect(createTransportClient(transport, hidden).connect()).rejects.toMatchObject(unknown('keepalive'));
  expect(() => createReconnectingClient(vi.fn<() => never>(), { clientId: 'unknown' }, new Policy())).toThrow(
    expect.objectContaining(unknown('reconnectPeriod', 'reconnect')),
  );
  expect(open).not.toHaveBeenCalled();
});

test('the check does not read a known getter of a class', async () => {
  const { open, transport } = refusing();
  const read = vi.fn<(name: string) => void>();
  class Config {
    readonly clientId = 'known';
    get onDiagnostic(): undefined {
      read('onDiagnostic');
      return undefined;
    }
  }
  checkOptionNames(new Config(), 'test', { clientId: 0, onDiagnostic: 0 });
  expect(read).not.toHaveBeenCalled();
  await expect(createTransportClient(transport, new Config()).connect()).rejects.toThrow('opened');
  expect(open).toHaveBeenCalledOnce();
});

test('the check reads an unknown getter once, also when a subclass overrides it', () => {
  const read = vi.fn<() => void>();
  class Config {
    get extra(): undefined {
      read();
      return undefined;
    }
  }
  class Changed extends Config {
    override get extra(): undefined {
      read();
      return undefined;
    }
  }
  checkOptionNames(new Changed(), 'test', { clientId: 0 });
  expect(read).toHaveBeenCalledOnce();
});

test('a client reads the two authentication fields once', async () => {
  const { transport } = refusing();
  const read = vi.fn<(name: string) => void>();
  class Config {
    readonly clientId = 'once';
    get authenticationMethod(): undefined {
      read('authenticationMethod');
      return undefined;
    }
    get authenticationData(): undefined {
      read('authenticationData');
      return undefined;
    }
  }
  await expect(createTransportClient(transport, new Config()).connect()).rejects.toThrow('opened');
  expect(read.mock.calls).toEqual([['authenticationMethod'], ['authenticationData']]);
});
