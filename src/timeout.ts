import { MqttError } from './mqttError.js';

/** The limit for an operation of a session. Without a value it is 3 seconds. */
export function resolveTimeout(timeoutMs = 3000): number {
  if (!Number.isInteger(timeoutMs) || timeoutMs <= 0 || timeoutMs > 2_147_483_647) {
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT timeout must be a positive integer and fit in a timer');
  }
  return timeoutMs;
}

/** The limit for a connection attempt. Without a value it is 30 seconds, because a slow link needs several round trips. */
export function resolveConnectTimeout(connectTimeoutMs = 30_000): number {
  return resolveTimeout(connectTimeoutMs);
}
