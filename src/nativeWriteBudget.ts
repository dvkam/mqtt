import { MqttError } from './mqttError.js';

export type WriteTraffic = 'publication' | 'control';

export interface NativeWriteLimits {
  /** Maximum bytes that the socket has not sent, a positive integer. Defaults to 1 MiB. */
  maxBufferedBytes?: number;
  /** The part of `maxBufferedBytes` that publications cannot use. Defaults to 128 KiB or a quarter of `maxBufferedBytes`. */
  reservedControlBytes?: number;
}

export function resolveNativeWriteLimits(options: Readonly<NativeWriteLimits>) {
  const { maxBufferedBytes = 1024 * 1024 } = options;
  // A BigInt cannot be divided by a number, so an invalid total has no default reserve.
  const quarter = Number.isSafeInteger(maxBufferedBytes) ? Math.floor(maxBufferedBytes / 4) : 0;
  const { reservedControlBytes = Math.min(128 * 1024, quarter) } = options;
  if (
    !Number.isSafeInteger(maxBufferedBytes) ||
    maxBufferedBytes <= 0 ||
    !Number.isSafeInteger(reservedControlBytes) ||
    reservedControlBytes < 0 ||
    reservedControlBytes > maxBufferedBytes
  ) {
    throw new MqttError(
      'ERR_MQTT_INVALID_ARGUMENT',
      'Native write limits require a positive safe budget and a reserve from zero through that budget',
    );
  }
  return { maxBufferedBytes, reservedControlBytes };
}

export function allowsNativeWrite(
  limits: Readonly<ReturnType<typeof resolveNativeWriteLimits>>,
  bufferedBytes: number,
  messageBytes: number,
  traffic: WriteTraffic,
): boolean {
  if (!Number.isSafeInteger(bufferedBytes) || bufferedBytes < 0 || !Number.isSafeInteger(messageBytes) || messageBytes < 0)
    return false;
  switch (traffic) {
    case 'publication':
      return messageBytes <= limits.maxBufferedBytes - limits.reservedControlBytes - bufferedBytes;
    case 'control':
      return messageBytes <= limits.maxBufferedBytes - bufferedBytes;
    default:
      return false;
  }
}

/**
 * A refused publication leaves the session usable, so its caller can try again later. A refused control packet ends the
 * session, and its error rejects every pending call. ERR_MQTT_CAPACITY would tell those callers to try again.
 */
export function writeBudgetExceeded(name: string, traffic: WriteTraffic): MqttError {
  return new MqttError(traffic === 'publication' ? 'ERR_MQTT_CAPACITY' : 'ERR_MQTT_TRANSPORT', name + ' write budget exceeded');
}

// The proof must outlive neither the failed attempt nor its error.
const nativeBudgetFailures = new WeakMap<Readonly<Error>, WeakSet<object>>();
const refusedAttempts = new WeakSet();

export function recordNativeBudgetFailure<Failure extends Readonly<Error>>(attempt: object, failure: Failure): Failure {
  nativeBudgetFailures.set(failure, new WeakSet([attempt]));
  refusedAttempts.add(attempt);
  return failure;
}

/** Whether the budget refused `attempt`. True as soon as the write returns, before the rejection of its promise arrives. */
export function refusedByBudget(attempt: object): boolean {
  return refusedAttempts.has(attempt);
}

export function takeNativeBudgetFailure(attempt: object, reason: unknown): Readonly<Error> | undefined {
  if (!(reason instanceof Error) || nativeBudgetFailures.get(reason)?.has(attempt) !== true) return undefined;
  nativeBudgetFailures.delete(reason);
  return reason;
}
