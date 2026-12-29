/** A handler that settles within this many microtasks still adds its acknowledgment to the write that waits. */
const IDLE_TURNS = 4;
/** After this many milliseconds the next handler waits until the acknowledgments so far are written. */
const SLICE_MS = 2;

export interface AcknowledgmentHost {
  /** Whether a handler runs that can still add an acknowledgment to this write. */
  readonly busy: () => boolean;
  /**
   * How many of the first entries the next write can carry. The write that follows does not check again. 0 means that the
   * connection closes and has no room for the first one. On an open connection this throws, and the session ends before a
   * later acknowledgment can pass that one.
   */
  readonly room: (entries: readonly number[]) => number;
  /**
   * Write a PUBACK for each entry in order, in one piece. An entry is a Packet Identifier, negative for a message without
   * a handler.
   */
  readonly write: (entries: readonly number[]) => Promise<void>;
  /** A write has completed. */
  readonly wrote: () => void;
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
  /** The connection ends. No write starts after this call, except in `last`. */
  end(): void;
  /**
   * Submit the acknowledgments that no write has taken, in the caller's turn, because a DISCONNECT or the end of the
   * transport follows. `write` leaves out those without room, and the broker sends their messages again. The connection
   * ends after these writes, so their failure changes nothing.
   */
  last(write: AcknowledgmentHost['write']): void;
}

/**
 * Joins the PUBACKs of the messages that arrived together, because one socket write for each costs more than the rest of
 * the delivery. MQTT-4.6.0-2 fixes their order and no rule limits how many leave together. One write is pending at a
 * time. The others wait here and keep their place in the Receive Maximum, which bounds how many there can be.
 *
 * `room` reads the counter of a custom transport, which can deliver a message or end the connection. An entry therefore
 * stays in the list until its write starts, and `ended` is read again after `room`.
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

  function end(): void {
    ended = true;
    wake();
  }

  /** Remove the first entries for the write that starts next. */
  function take(count: number): readonly number[] {
    if (count < entries.length) return entries.splice(0, count);
    const taken = entries;
    entries = [];
    return taken;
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
    let count = 0;
    try {
      if (!ended) count = host.room(entries);
    } catch (reason) {
      host.fail(reason);
    }
    // Without room the entries wait for `last`.
    if (count === 0) active = false;
    else if (!ended) host.write(take(count)).then(settled, failed);
  }

  function settled(): void {
    host.wrote();
    if (paused && entries.length === 0) {
      paused = false;
      host.resume();
    }
    flush();
  }

  function failed(reason: unknown): void {
    entries = [];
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
      if (ended || (!active && entries.length === 0)) return undefined;
      return new Promise((resolve) => {
        waiting.push(resolve);
      });
    },
    end,
    last(write) {
      while (entries.length > 0) {
        const count = host.room(entries);
        if (count === 0) break;
        write(take(count)).catch(ignore);
      }
      entries = [];
    },
  };
}

function ignore(): void {}
