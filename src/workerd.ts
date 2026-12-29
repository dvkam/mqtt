import { MqttError } from './mqttError.js';
import type { ClientFactory } from './session.js';
import { createTcpClient as createNodeTcpClient } from './tcpClient.js';
import type { ByteClientOptions } from './transportCore.js';

// The names below replace those of the Node entry. An explicit export wins over a star export.
export * from './index.js';

/** The runtime chooses the certificates, the protocol version and the server name, so there is nothing to set. */
export type TcpTlsOptions = Record<string, never>;

export interface TcpClientOptions extends ByteClientOptions<Buffer> {
  /** The broker's host name or address. */
  host: string;
  /** Defaults to 1883 or 8883 with `tls`. */
  port?: number;
  /** Connects over TLS with the certificate check of the runtime. Only an empty object is allowed. */
  tls?: TcpTlsOptions;
}

/**
 * Create a one-shot client for a Cloudflare Worker. workerd implements `node:tls` without its settings. It ignores a `ca`
 * or a client certificate and connects anyway, so a setting that Node would honor is an error here.
 */
// oxlint-disable-next-line typescript/prefer-readonly-parameter-types -- Removing it would cost developer experience. The only type the rule accepts here is `ReadonlyDeep<TcpClientOptions>`, and `ReadonlyDeep` is not exported. A consumer who reads the declaration of `createTcpClient`, or types a variable for its options, would meet a type they cannot import and would have to copy its definition.
export function createTcpClient(options: Readonly<TcpClientOptions>): ClientFactory<Buffer> {
  const { tls, ...rest } = options;
  if (tls === undefined) return createNodeTcpClient(rest);
  // A JavaScript caller can pass a setting of Node. The loop also finds an inherited one.
  const settings: Readonly<Record<string, unknown>> = tls;
  for (const name in settings) {
    if (settings[name] !== undefined)
      throw new MqttError(
        'ERR_MQTT_INVALID_ARGUMENT',
        'Cloudflare Workers do not support the TLS option ' + name + '. Use tls: {}',
      );
  }
  return createNodeTcpClient({ ...rest, tls: {} });
}
