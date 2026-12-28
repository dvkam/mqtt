import { MqttError } from '../mqttError.js';

// Read on first use, so an AbortSignal polyfill installed after this module loads is still found.
let abortedGetter: (() => unknown) | undefined;

/**
 * Whether `value` is an AbortSignal. The `aborted` getter checks the internal brand, so a signal from another realm, such as
 * an iframe, passes and an object that only looks like a signal does not.
 */
export function isAbortSignal(value: unknown): value is AbortSignal {
  if (typeof value !== 'object' || value === null) return false;
  abortedGetter ??=
    typeof AbortSignal === 'function' ? Reflect.getOwnPropertyDescriptor(AbortSignal.prototype, 'aborted')?.get : undefined;
  if (abortedGetter === undefined) return false;
  try {
    abortedGetter.call(value);
    return true;
  } catch {
    return false;
  }
}

/** Checks the `signal` option of a client. A value that is not a signal would fail only once the client listens to it. */
export function checkConnectionSignal(value: unknown): void {
  if (value !== undefined && !isAbortSignal(value))
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'MQTT connection signal must be an AbortSignal');
}
