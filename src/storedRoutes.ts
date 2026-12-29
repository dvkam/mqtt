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
  /** Whether an earlier process made the subscriptions and no client of this one named the handlers of its filters. */
  private incomplete = false;

  /** Whether `complete` can still add the handler of a subscription that an earlier process made. */
  get completable(): boolean {
    return this.incomplete;
  }

  override clear(): void {
    super.clear();
    this.incomplete = false;
  }

  /** The client continues a broker session whose subscriptions an earlier process made, and `handlers` belong to them. */
  adopt(handlers: readonly FilterTarget[]): void {
    this.clear();
    this.unidentified = true;
    this.incomplete = true;
    for (const [filter, target] of handlers) this.restore(filter, target);
  }

  /**
   * A client that resumed the adopted session names the handlers of its filters. Only the first one that has any fills the
   * gaps. After that this process knows the subscriptions, and a new filter needs an accepted SUBSCRIBE.
   */
  complete(handlers: readonly FilterTarget[]): void {
    if (!this.incomplete || handlers.length === 0) return;
    this.incomplete = false;
    const known = new Set(this.filters.keys());
    for (const [filter, target] of handlers) if (!known.has(filter)) this.restore(filter, target);
  }

  protected override chooseIdentifier(filter: string): number {
    return filterIdentifier(filter);
  }

  private restore(filter: string, target: Readonly<RouteTarget>): void {
    const state = this.filter(filter);
    state.ambiguous = true;
    this.name(filter, state);
    state.route = { ...target, identified: true };
  }
}
