import { MqttError } from '../mqttError.js';

/** The names that a function accepts as options. A `Record` of a type's keys makes the compiler report a missing name. */
export type OptionNames = Readonly<Record<string, 0>>;

/**
 * Reject an option that no code reads. TypeScript reports it in an object literal, but not in a variable and not in
 * JavaScript, and the client would then run with a default that the caller believes to have changed.
 */
export function checkOptionNames(options: object, kind: string, ...known: readonly OptionNames[]): void {
  // A getter of a class counts as an option as in `ownOptions`. A subclass can override it, so collect the names first and
  // read each unknown one once. Reading a known getter here would run it before the other checks.
  const names = new Set<string | symbol>();
  for (let source: object | null = options; source !== null && source !== Object.prototype; source = Reflect.getPrototypeOf(source))
    for (const name of Reflect.ownKeys(source)) if (source === options || !(name in Object.prototype)) names.add(name);
  for (const name of names)
    if (typeof name === 'string' && !known.some((list) => Object.hasOwn(list, name)) && Reflect.get(options, name) !== undefined)
      throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', 'Unknown ' + kind + ' option ' + name);
}
