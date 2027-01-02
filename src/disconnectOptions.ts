import { MqttError } from './mqttError.js';
import type { DisconnectOptions } from './session.js';
import { resolveTimeout } from './timeout.js';
import { checkOptionNames } from './util/knownOptions.js';

/** Read each option once and check it. The reconnecting client does this before it stops, so that a caller can correct it. */
export function captureDisconnect(options: Readonly<DisconnectOptions> | undefined): DisconnectOptions & { drain: boolean } {
  const { drain = true, drainTimeoutMs, reasonCode, ...rest } = options ?? {};
  checkOptionNames(rest, 'disconnect');
  const code: unknown = reasonCode;
  if (code !== undefined && code !== 0 && code !== 4)
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Unsupported MQTT disconnect reason code');
  return {
    drain,
    ...(drainTimeoutMs === undefined ? {} : { drainTimeoutMs: resolveTimeout(drainTimeoutMs) }),
    ...(reasonCode === undefined ? {} : { reasonCode }),
  };
}
