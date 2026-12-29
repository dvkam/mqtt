import type { OutboxEntry, OutboxReceipt, OutboxResult } from './outbox.js';
import type { ReadonlyDeep } from './util/bytes.js';

export interface BoxCounts {
  readonly queued: number;
  readonly linked: number;
  readonly results: number;
  readonly bytes: number;
  readonly oldestAddedAt?: number;
  readonly nextExpiry?: number;
}

export type ResultPage = readonly { readonly sequence: string; readonly result: OutboxResult }[];

export type BoxCommand =
  | {
      kind: 'add';
      id: string;
      generated: boolean;
      topic: string;
      packet: ArrayBuffer;
      addedAt: number;
      expiresAt?: number;
      maxItems: number;
      maxBytes: number;
    }
  | { kind: 'lookup'; id: string }
  | { kind: 'next' }
  | { kind: 'expire' }
  | { kind: 'collect'; keys: readonly { id: string; sequence: string }[] };

export type BoxResponse =
  | { kind: 'receipt'; receipt: OutboxReceipt }
  | { kind: 'lookup'; entry?: OutboxEntry }
  | { kind: 'settled'; result: OutboxResult }
  | { kind: 'next'; page: ResultPage }
  | { kind: 'conflict' | 'maxItems' | 'maxBytes' | 'done' };

export interface BoxBatch {
  readonly outbox: readonly BoxCommand[];
}
export interface BoxReply {
  readonly outbox: readonly BoxResponse[];
  readonly counts: BoxCounts;
}

export interface BoxDriver {
  readonly open: (counts: BoxCounts, send: (take: () => BoxBatch & { buffers: ArrayBuffer[] }) => void) => void;
  readonly reply: (reply: ReadonlyDeep<BoxReply>) => void;
  readonly fail: (error: Readonly<Error>) => void;
  readonly close: () => void;
  readonly busy: () => boolean;
}

// A wall clock adjustment must not restore elapsed lifetime during this process.
export function outboxTime(): number {
  return Math.max(Date.now(), Math.floor(performance.timeOrigin + performance.now()));
}
