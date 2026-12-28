/**
 * A promise that rejects with `reason`, whatever its type. Functions on the message path are not `async`, because that
 * costs a promise and a suspended call per message. They return this where an `async` function would throw.
 */
export async function rejected(reason: unknown): Promise<never> {
  const { promise, reject } = Promise.withResolvers<never>();
  reject(reason);
  return promise;
}
