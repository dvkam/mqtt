import type { ReadonlyDeep } from './util/bytes.js';

// This capability contains no Node types. A file supplies the implementation only to its own lease.
export interface BoxLink {
  readonly sequence: string;
  readonly id: string;
  readonly expiresAt?: number;
  readonly ceiling?: number;
}

export interface BoxCounts {
  readonly guard?: string;
  readonly queued: number;
  readonly linked: number;
  readonly results: number;
  readonly bytes: number;
  readonly oldestAddedAt?: number;
  readonly nextExpiry?: number;
}

export interface BoxCommit {
  readonly linked: readonly string[];
  readonly committed: BoxCounts;
  readonly expired: readonly string[];
}

type Send = (packet: ReadonlyDeep<import('./wireCodec.js').ClientPacket>, wait?: boolean) => Promise<void>;
export interface BoxSender {
  readonly maxInFlight: number;
  readonly acknowledge: (id: number, resent: boolean) => boolean;
  readonly wrap: (
    normal: Readonly<{ send: Send }>,
    drain: Pick<import('./nativeDrain.js').NativeDrain, 'ready' | 'defer'>,
    write: import('./byteTransport.js').ByteWriter['write'],
  ) => Send;
  readonly activate: (
    connection: Readonly<import('./session.js').ConnectionInfo>,
    pool: Pick<
      import('./publicationAdmission.js').PublicationAdmission,
      'reserve' | 'release' | 'byteLimit' | 'packetLimit' | 'limits' | 'status'
    >,
    outbound: Pick<
      import('./outboundQosOne.js').OutboundQosOne<import('./publication.js').OutgoingPublication>,
      'enqueue' | 'activeCount'
    >,
    abort: (error: Readonly<Error>) => void,
  ) => void;
  readonly stop: () => void;
  readonly ready: () => void;
  readonly committed: (reply: ReadonlyDeep<BoxCommit>) => void;
  readonly wake: () => void;
  readonly fail: (error: Readonly<Error>) => void;
  readonly release: () => void;
}
