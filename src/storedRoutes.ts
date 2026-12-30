import { maxIdentifier, SubscriptionRoutes, type RouteTarget } from './subscriptionRoutes.js';

/** A filter and the handler of its subscription. */
export type FilterTarget = readonly [filter: string, target: RouteTarget];

/**
 * The Subscription Identifier of a filter, the FNV-1a hash of its UTF-8 bytes. A restarted process gets the same one
 * without a record of it. When two filters share one, the client compares the topic of a message with both.
 */
export function filterIdentifier(filter: string): number {
  let value = 0x811c9dc5;
  for (const byte of Buffer.from(filter)) value = Math.imul(value ^ byte, 0x01000193);
  return ((value >>> 0) % maxIdentifier) + 1;
}

/** The subscription handlers of a session that outlives the process. */
export class StoredRoutes extends SubscriptionRoutes {
  /**
   * What this process knows about the subscriptions of an earlier one. `open` lasts until a client resumed the session.
   * `unnamed` says that nobody named a handler for them.
   */
  private adopted: 'open' | 'unnamed' | undefined;

  override clear(): void {
    super.clear();
    this.adopted = undefined;
  }

  /**
   * The client continues a broker session whose subscriptions an earlier process made. `handlers` belong to them. Without
   * that list, `complete` can supply it.
   */
  adopt(handlers: readonly FilterTarget[] | undefined): void {
    this.clear();
    this.unidentified = true;
    if (handlers === undefined) this.adopted = 'open';
    else this.restore(handlers);
  }

  /**
   * A client resumed the session, and `handlers` are those of its subscriptions. From here on this process can change the
   * subscriptions, so a later client needs an accepted SUBSCRIBE for each handler.
   */
  complete(handlers: readonly FilterTarget[]): void {
    if (this.adopted === 'open') this.restore(handlers);
  }

  /** Whether an earlier process can have made subscriptions that have no handler, also after `complete(handlers)`. */
  unnamed(handlers: readonly FilterTarget[]): boolean {
    return this.adopted === 'unnamed' || (this.adopted === 'open' && handlers.length === 0);
  }

  protected override chooseIdentifier(filter: string): number {
    return filterIdentifier(filter);
  }

  protected override sharesIdentifier(): boolean {
    return false;
  }

  private restore(handlers: readonly FilterTarget[]): void {
    this.adopted = handlers.length === 0 ? 'unnamed' : undefined;
    for (const [filter, target] of handlers) {
      const state = this.filter(filter);
      state.ambiguous = true;
      this.name(filter, state);
      state.route = { ...target, identified: true };
      state.confirmed = true;
    }
  }
}
