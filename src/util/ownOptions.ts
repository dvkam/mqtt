/**
 * Copy options into own enumerable properties. A spread leaves out the getters and the methods of a class, so a class
 * with `get tls()` would lose its TLS settings and connect without encryption.
 */
export function ownOptions<Options extends object>(options: Options): Options {
  const copy: Options = { ...options };
  // The names on Object.prototype are already in the copy. Its `constructor` keeps the one of a class out as well.
  for (let source: unknown = options; typeof source === 'object' && source !== null; source = Object.getPrototypeOf(source))
    for (const name of Object.getOwnPropertyNames(source)) if (!(name in copy)) Reflect.set(copy, name, Reflect.get(options, name));
  return copy;
}
