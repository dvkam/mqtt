/**
 * A promise that rejects with `reason`, whatever its type. Functions on the message path are not `async`, because that
 * costs a promise and a suspended call per message. They return this where an `async` function would throw.
 */
export async function rejected(reason: unknown): Promise<never> {
  // oxlint-disable-next-line typescript/prefer-promise-reject-errors -- Removing it would cost developer experience. A caller's AbortSignal and a custom transport can throw a value of any type, and the caller of `publish` gets that value unchanged.
  return Promise.reject(reason);
}
