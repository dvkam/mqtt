import { MqttError } from '../mqttError.js';

/** The names that a function accepts as options. A `Record` of a type's keys makes the compiler report a missing name. */
export type OptionNames = Readonly<Record<string, 0>>;

function checkObject(options: unknown, kind: string): asserts options is object {
  if (typeof options !== 'object' || options === null)
    throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', `MQTT ${kind} options must be an object`);
}

/**
 * The options of a call that works without them. `null` means none, as `undefined` does, because it holds no option that
 * could get lost. Taking a value such as `false` apart would leave every option out.
 */
export function optionalOptions<Options extends object>(options: Options | null | undefined, kind: string): Partial<Options> {
  if (options === undefined || options === null) return {};
  checkObject(options, kind);
  return options;
}

/**
 * Reject an option that no code reads. TypeScript reports it in an object literal, but not in a variable and not in
 * JavaScript, and the client would then run with a default that the caller believes to have changed. An unknown name with
 * the value `undefined` passes, so that a caller can leave an option out with a condition.
 *
 * A function that takes its options apart passes the rest of them without names. The compiler then reports an option that
 * the function did not take.
 */
export function checkOptionNames<Rest extends object>(rest: [keyof Rest] extends [never] ? Rest : never, kind: string): void;
export function checkOptionNames(options: unknown, kind: string, known: OptionNames, own?: OptionNames): void;
export function checkOptionNames(options: unknown, kind: string, known: OptionNames = {}, own: OptionNames = known): void {
  checkObject(options, kind);
  // The client reads an option through the prototype chain, so a getter or a method of a class counts as well. `in` also
  // finds the names on Object.prototype, such as the `constructor` of a class.
  const read = new Set<string>();
  for (let source: object | null = options; source !== null; source = Reflect.getPrototypeOf(source))
    for (const name of Object.getOwnPropertyNames(source)) {
      // A getter that a subclass overrides appears twice. Read it once, because it can return another value the next time.
      if (name in known || name in own || read.has(name)) continue;
      read.add(name);
      if (Reflect.get(options, name) !== undefined)
        throw new MqttError('ERR_MQTT_INVALID_ARGUMENT', `Unknown MQTT ${kind} option ${JSON.stringify(name.slice(0, 64))}`);
    }
}
