/**
 * A first-in, first-out queue over a ring that grows by doubling up to `capacity`, so a long backlog keeps no slot of an
 * item that already left and a short one allocates few.
 */
export class InboundQueue<Item> {
  private items: (Item | undefined)[] = [];
  private head = 0;
  private count = 0;
  private readonly capacity: number;

  constructor(capacity: number) {
    this.capacity = capacity;
  }

  get size(): number {
    return this.count;
  }

  /** Append `item`. The caller keeps the size below `capacity`. */
  push(item: Item): void {
    if (this.count === this.items.length) this.grow();
    this.items[(this.head + this.count) % this.items.length] = item;
    this.count++;
  }

  shift(): Item | undefined {
    if (this.count === 0) return undefined;
    const item = this.items[this.head];
    this.items[this.head] = undefined;
    this.head = (this.head + 1) % this.items.length;
    this.count--;
    return item;
  }

  clear(): void {
    this.items = [];
    this.head = 0;
    this.count = 0;
  }

  private grow(): void {
    const length = Math.min(this.capacity, Math.max(8, this.items.length * 2));
    const grown: (Item | undefined)[] = [];
    for (let index = 0; index < length; index++)
      grown.push(index < this.count ? this.items[(this.head + index) % this.items.length] : undefined);
    this.items = grown;
    this.head = 0;
  }
}
