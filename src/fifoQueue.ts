/**
 * A first-in, first-out queue. `Array.shift` moves every remaining element of a large array, which costs more than the
 * rest of the receive path when a client sets a large Receive Maximum. This queue moves an index instead, and it copies
 * the rest only after it consumed at least half of a long array. The cost of the copies stays constant per item.
 */
export class FifoQueue<Item extends object> {
  private items: (Item | undefined)[] = [];
  private head = 0;

  get size(): number {
    return this.items.length - this.head;
  }

  push(item: Item): void {
    this.items.push(item);
  }

  /** Remove the oldest item. Undefined when the queue is empty. */
  shift(): Item | undefined {
    const item = this.items[this.head];
    if (item === undefined) return undefined;
    // The queue must not keep a message that the application already has.
    this.items[this.head] = undefined;
    this.head += 1;
    if (this.head === this.items.length) this.clear();
    else if (this.head >= 1024 && this.head * 2 >= this.items.length) {
      this.items = this.items.slice(this.head);
      this.head = 0;
    }
    return item;
  }

  clear(): void {
    this.items.length = 0;
    this.head = 0;
  }
}
