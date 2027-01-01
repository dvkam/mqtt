import { MqttError } from '../mqttError.js';

/** The names that a function accepts as options. A `Record` of a type's keys makes the compiler report a missing name. */
export type OptionNames = Readonly<Record<string, 0>>;

/**
 * Reject an option that no code reads. TypeScript reports it in an object literal, but not in a variable and not in
 * JavaScript, and the client would then run with a default that the caller believes to have changed.
 */
export function checkOptionNames(options: object, kind: string, ...known: readonly OptionNames[]): void {
  // Reading a known option here would call its getter before the other checks.
  for (const name of Object.keys(options))
    if (!known.some((names) => Object.hasOwn(names, name)) && Reflect.get(options, name) !== undefined)
      throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Unknown ' + kind + ' option ' + name);
}
