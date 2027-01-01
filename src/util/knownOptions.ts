import { MqttError } from '../mqttError.js';

/** The names that a function accepts as options. A `Record` of a type's keys makes the compiler report a missing name. */
export type OptionNames = Readonly<Record<string, 0>>;

/**
 * Reject an option that no code reads. TypeScript reports it in an object literal, but not in a variable and not in
 * JavaScript, and the client would then run with a default that the caller believes to have changed.
 */
export function checkOptionNames(options: object, kind: string, ...known: readonly OptionNames[]): void {
  // A getter of a class counts as an option as in `ownOptions`, but only an unknown name reads its value here. A known
  // getter would otherwise run before the other checks.
  for (let source: object | null = options; source !== null && source !== Object.prototype; source = Reflect.getPrototypeOf(source))
    for (const name of Reflect.ownKeys(source))
      if (
        typeof name === 'string' &&
        !(name in Object.prototype && source !== options) &&
        !known.some((names) => Object.hasOwn(names, name)) &&
        Reflect.get(options, name) !== undefined
      )
        throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Unknown ' + kind + ' option ' + name);
}
