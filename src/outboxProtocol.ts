import type { BoxCommit, BoxCounts, BoxLink, BoxSender } from './outboxLease.js';
export type { BoxCommit, BoxCounts, BoxLink, BoxSender } from './outboxLease.js';
import type { OutboxEntry, OutboxReceipt, OutboxResult } from './outbox.js';
import type { ReadonlyDeep } from './util/bytes.js';

export type Unsendable = Extract<OutboxResult, { kind: 'unsendable' }>['reason'];
export type BoxChange =
  | { kind: 'link' | 'resume'; sequence: string; id: number }
  | { kind: 'settle'; sequence: string; id: number; code: number }
  | { kind: 'withdraw'; sequence: string; id: number; reason: Unsendable | 'expired' };

export interface BoxItem {
  readonly packet: Uint8Array;
  readonly link: BoxLink;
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
  | {
      kind: 'pick';
      items: number;
      bytes: number;
      packetLimit: number;
      byteLimit: number;
      qosOne: boolean;
      retainAvailable: boolean;
    }
  | { kind: 'reject'; sequence: string; reason: Unsendable }
  | { kind: 'probe'; id: string; digest: string }
  | { kind: 'fence' }
  | { kind: 'lookup'; id: string }
  | { kind: 'next' }
  | { kind: 'expire' }
  | { kind: 'collect'; keys: readonly { id: string; sequence: string }[] };

export type BoxResponse =
  | { kind: 'pick'; changed: boolean; entries: readonly BoxItem[] }
  | { kind: 'fence'; next: string; first: string }
  | { kind: 'missing' }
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
  readonly claim: (journal: SenderJournal, attached: boolean) => BoxSender;
  readonly committed: (reply: ReadonlyDeep<BoxCommit>) => void;
  readonly guard: () => string | undefined;
  readonly attached: (attached: boolean) => void;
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

export function remaining({ expiresAt, ceiling }: BoxLink, now: number): number | undefined {
  return expiresAt === undefined ? undefined : Math.max(0, Math.min(ceiling ?? 0xffff_ffff, Math.floor((expiresAt - now) / 1000)));
}

export interface SenderJournal {
  readonly recorded: import('./sessionState.js').SessionLease['recorded'];
  readonly forget: (id: number, reason?: Unsendable | 'expired', skipped?: boolean) => void;
  readonly commit: NonNullable<import('./sessionState.js').SessionLease['commit']>;
}
