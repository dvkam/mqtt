import { MqttError } from './mqttError.js';
import type { TcpTlsOptions } from './tcpClient.js';
import { checkOptionNames } from './util/knownOptions.js';

/** The TLS settings of both Node clients. */
export const tlsNames: Readonly<Record<keyof TcpTlsOptions, 0>> = {
  ca: 0,
  cert: 0,
  key: 0,
  pfx: 0,
  passphrase: 0,
  crl: 0,
  minVersion: 0,
  maxVersion: 0,
  ciphers: 0,
  sigalgs: 0,
  ecdhCurve: 0,
  secureContext: 0,
  servername: 0,
  ALPNProtocols: 0,
};

/** `tls: true` would connect, but with none of the settings that the caller may expect from it. */
export function checkTlsNames(tls: unknown): void {
  if (tls === undefined) return;
  if (typeof tls !== 'object' || tls === null) throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'tls must be an object');
  checkOptionNames(tls, 'tls', tlsNames);
}
