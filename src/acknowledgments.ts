/** A handler that settles within this many microtasks still adds its acknowledgment to the write that waits. */
const IDLE_TURNS = 4;
/** After this many milliseconds the next handler waits until the acknowledgments so far are written. */
const SLICE_MS = 2;

export interface AcknowledgmentHost {
  /** Whether a handler runs that can still add an acknowledgment to this write. */
  readonly busy: () => boolean;
  /**
   * Write a PUBACK for each entry in order, in one piece. An entry is a Packet Identifier, negative for a message without
   * a handler. Returns undefined, and writes nothing, when the entries do not fit together. One entry always gives a
   * promise, which rejects when it does not fit.
   */
  readonly write: (entries: readonly number[]) => Promise<void> | undefined;
  /** The write that `pause` asked to wait for has settled. */
  readonly resume: () => void;
  readonly fail: (reason: unknown) => void;
}

export interface Acknowledgments {
  add(entry: number): void;
  /** Whether the handlers since the first waiting acknowledgment took so long that the next one has to wait for `resume`. */
  pause(): boolean;
  /**
   * Settles once every acknowledgment so far is written or the connection ended, for a packet that must not pass them.
   * Undefined if none waits.
   */
  written(): Promise<void> | undefined;
  /** Start no more writes. Returns the entries that no write has taken, for the last write of a connection. */
  end(): readonly number[];
}

/**
 * Joins the PUBACKs of the messages that arrived together, because one socket write for each costs more than the rest of
 * the delivery. MQTT-4.6.0-2 fixes their order and no rule limits how many leave together. One write is pending at a
 * time. The others wait here and keep their place in the Receive Maximum, which bounds how many there can be.
 *
 * The first write starts on a microtask, because a transport can deliver a packet from inside its own write call and
 * the packet input does not take bytes while it handles one.
 */
export function joinAcknowledgments(host: Readonly<AcknowledgmentHost>): Acknowledgments {
  let entries: number[] = [];
  // From the first `add` until its write and all that follow have settled.
  let active = false;
  let ended = false;
  let turns = 0;
  let since = 0;
  let paused = false;
  let waiting: (() => void)[] = [];

  function wake(): void {
    const resumed = waiting;
    waiting = [];
    for (const resume of resumed) resume();
  }

  function end(): readonly number[] {
    const rest = entries;
    entries = [];
    ended = true;
    wake();
    return rest;
  }

  function flush(): void {
    if (!paused && waiting.length === 0 && turns < IDLE_TURNS && host.busy()) {
      turns += 1;
      queueMicrotask(flush);
      return;
    }
    if (entries.length === 0) {
      active = false;
      wake();
      return;
    }
    const group = entries;
    entries = [];
    let written = host.write(group);
    // A write budget with too little room for all of them gets the first half, and the others keep their place.
    for (let count = group.length >> 1; written === undefined; count >>= 1) {
      entries = group.slice(count);
      written = host.write(group.slice(0, count));
    }
    written.then(settled, failed);
  }

  function settled(): void {
    if (paused && entries.length === 0) {
      paused = false;
      host.resume();
    }
    flush();
  }

  function failed(reason: unknown): void {
    end();
    host.fail(reason);
  }

  return {
    add(entry) {
      if (ended) return;
      entries.push(entry);
      turns = 0;
      if (active) return;
      active = true;
      queueMicrotask(flush);
    },
    pause() {
      const now = performance.now();
      if (entries.length === 1) since = now;
      else if (now - since > SLICE_MS) paused = true;
      return paused;
    },
    written(): Promise<void> | undefined {
      if (!active || ended) return undefined;
      return new Promise((resolve) => {
        waiting.push(resolve);
      });
    },
    end,
  };
}
