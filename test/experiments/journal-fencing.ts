import { randomBytes } from 'node:crypto';
import { open, readdir, readFile, stat, unlink, type FileHandle } from 'node:fs/promises';
import { hostname, uptime } from 'node:os';
import { join } from 'node:path';
import {
  continuedJournalState,
  emptyJournalState,
  encodeFrame,
  encodeSegmentStart,
  journalMirror,
  recoverSegment,
  segmentNonceBytes,
  type JournalMirror,
  type JournalRecord,
  type JournalState,
  type SegmentOwner,
} from '../../src/journalFormat.js';
import type { OutgoingPublication } from '../../src/publication.js';
import type { ReadonlyBytes } from '../../src/util/bytes.js';

/**
 * Test-only local Linux POSIX verification harness for durable session journal restart and competing-writer fencing.
 * The package does not export this module. It exercises `src/journalFormat.ts` directly against real Linux files and
 * processes to verify fence-before-read + monotonic post-sync verification against pre-fix buggy protocols.
 *
 * Scope and unverified limits:
 * - Local Linux POSIX filesystems only. Windows (`fsync(dir)` fails and unlinking an open segment returns `EBUSY`),
 *   macOS (`fs/promises` does not issue `F_FULLFSYNC`), and NFS/network filesystems are not verified here.
 * - `SIGKILL` tests prove process restart under the same running kernel, not an OS crash, kernel reboot, physical
 *   power loss, or drive write-cache loss.
 * - Simultaneous openers racing on `G + 1` fail with `EEXIST` from `O_CREAT | O_EXCL`; retry/backoff is not implemented.
 * - Generations start at `1` (`highest + 1`) rather than the random initial generation planned for the production store.
 * - No `SessionLease`, `src/portable.ts`, or `src/reconnect.ts` integration is exercised here.
 */

export type FencingMode = 'strict' | 'read-before-fence' | 'pre-sync-check' | 'next-only-check';

export interface JournalHooks {
  readonly afterFence?: () => Promise<void>;
  readonly afterRead?: () => Promise<void>;
  readonly beforeWrite?: () => Promise<void>;
  readonly afterWrite?: () => Promise<void>;
  readonly afterSync?: () => Promise<void>;
}

export interface OpenJournalOptions {
  readonly directory: string;
  readonly clientId: string;
  readonly broker: string;
  readonly fencing?: FencingMode;
  readonly hooks?: Readonly<JournalHooks>;
}

export interface CommitResult {
  readonly sequence: number;
  readonly batch: number;
}

export interface JournalWriter {
  readonly generation: number;
  readonly recoveredTail: 'fresh' | 'clean' | 'torn';
  readonly state: () => JournalState;
  readonly appendPublication: (messageId: number, topic: string, payload: ReadonlyBytes, qos?: 1 | 2) => Promise<CommitResult>;
  readonly writeTornPublication: (messageId: number, topic: string, payload: ReadonlyBytes, cutBytes: number) => Promise<void>;
  readonly close: () => Promise<void>;
}

export class FencedWriterError extends Error {
  override name = 'FencedWriterError';
  constructor(generation: number) {
    super('Journal writer for generation ' + String(generation) + ' was fenced by a newer generation');
  }
}

const segmentPattern = /^segment-(\d+)\.mqttjnl$/u;
const segmentFileMode = 0o600;

export function segmentPath(directory: string, generation: number): string {
  return join(directory, 'segment-' + String(generation).padStart(20, '0') + '.mqttjnl');
}

async function syncDirectory(directory: string): Promise<void> {
  const handle = await open(directory, 'r');
  try {
    await handle.sync();
  } finally {
    await handle.close();
  }
}

async function statIfPresent(path: string): Promise<Readonly<{ dev: number; ino: number }> | undefined> {
  try {
    const info = await stat(path);
    return { dev: info.dev, ino: info.ino };
  } catch (error) {
    if (error instanceof Error && 'code' in error && error.code === 'ENOENT') return undefined;
    throw error;
  }
}

async function pathExists(path: string): Promise<boolean> {
  return (await statIfPresent(path)) !== undefined;
}

async function listGenerations(directory: string): Promise<number[]> {
  const entries = await readdir(directory);
  const generations: number[] = [];
  for (const name of entries) {
    const match = segmentPattern.exec(name);
    const digits = match?.[1];
    if (digits === undefined) continue;
    const generation = Number(digits);
    if (Number.isSafeInteger(generation) && generation > 0) generations.push(generation);
  }
  generations.sort((left, right) => right - left);
  return generations;
}

function currentOwner(): SegmentOwner {
  return {
    processId: process.pid,
    uptime: Math.floor(uptime()),
    host: hostname(),
    token: randomBytes(8).toString('hex'),
  };
}

function makePublication(topic: string, payload: ReadonlyBytes, qos: 1 | 2): OutgoingPublication {
  const bytes = new Uint8Array(payload);
  return {
    topic,
    payload: bytes,
    payloadBytes: bytes.length,
    retain: false,
    properties: undefined,
    propertyBytes: 1,
    ...(qos === 2 ? { qos: 2 } : {}),
  };
}

function emptySnapshotLimit(clientId: string, broker: string): number {
  const owner = currentOwner();
  const nonce = new Uint8Array(segmentNonceBytes);
  return encodeSegmentStart(1, nonce, owner, emptyJournalState(clientId, broker), 0).length + 64;
}

interface RecoveredJournal {
  readonly state: JournalState;
  readonly tail: 'fresh' | 'clean' | 'torn';
  readonly sourceGenerations: readonly number[];
}

async function recoverFromDirectory(
  directory: string,
  generations: readonly number[],
  clientId: string,
  broker: string,
): Promise<RecoveredJournal> {
  for (const generation of generations) {
    const path = segmentPath(directory, generation);
    const bytes = await readFile(path);
    const result = recoverSegment(bytes, generation);
    if (result.outcome === 'incomplete') continue;
    if (result.outcome === 'unreadable')
      throw new Error('Journal segment ' + String(generation) + ' is unreadable (' + result.reason + '): ' + result.detail);
    if (result.state.clientId !== clientId || result.state.broker !== broker)
      throw new Error('Journal segment ' + String(generation) + ' belongs to another session');
    return {
      state: continuedJournalState(result.state, result.time),
      tail: result.tail,
      sourceGenerations: generations,
    };
  }
  const maxFreshBytes = emptySnapshotLimit(clientId, broker);
  for (const generation of generations) {
    const info = await stat(segmentPath(directory, generation));
    if (info.size > maxFreshBytes)
      throw new Error('Journal segment ' + String(generation) + ' is incomplete and larger than an empty snapshot');
  }
  return {
    state: emptyJournalState(clientId, broker),
    tail: 'fresh',
    sourceGenerations: generations,
  };
}

async function writeSegmentStart(
  handle: Readonly<FileHandle>,
  generation: number,
  nonce: ReadonlyBytes,
  owner: SegmentOwner,
  state: JournalState,
  time: number,
): Promise<number> {
  const start = encodeSegmentStart(generation, nonce, owner, state, time);
  const guard = encodeFrame({ nonce, batch: 2, epoch: state.epoch, time, records: [] });
  const combined = new Uint8Array(start.length + guard.length);
  combined.set(start, 0);
  combined.set(guard, start.length);
  await handle.write(combined, 0, combined.length, 0);
  await handle.sync();
  return combined.length;
}

/**
 * Open or take over a journal directory. Under `strict` fencing, the new writer creates `G + 1` with `O_CREAT | O_EXCL`
 * and syncs the directory before reading `G`. Under `read-before-fence`, it reads `G` before creating `G + 1` to
 * reproduce the pre-fix competing-writer loss bug.
 */
export async function openJournal(options: Readonly<OpenJournalOptions>): Promise<JournalWriter> {
  const { directory, clientId, broker, fencing = 'strict', hooks } = options;
  const existing = await listGenerations(directory);
  const highest = existing[0] ?? 0;
  const generation = highest + 1;
  const nextPath = segmentPath(directory, generation);
  const owner = currentOwner();
  const nonce = new Uint8Array(randomBytes(segmentNonceBytes));

  let handle: FileHandle;
  let recovered: RecoveredJournal;

  if (fencing === 'read-before-fence') {
    recovered = await recoverFromDirectory(directory, existing, clientId, broker);
    await hooks?.afterRead?.();
    handle = await open(nextPath, 'wx', segmentFileMode);
    try {
      await syncDirectory(directory);
      await hooks?.afterFence?.();
    } catch (error) {
      await handle.close();
      throw error;
    }
  } else {
    handle = await open(nextPath, 'wx', segmentFileMode);
    try {
      await syncDirectory(directory);
      await hooks?.afterFence?.();
      recovered = await recoverFromDirectory(directory, existing, clientId, broker);
      await hooks?.afterRead?.();
    } catch (error) {
      await handle.close();
      throw error;
    }
  }

  let closed = false;
  let fenced = false;
  let batch = 2;
  let offset = 0;
  let ownStat: Readonly<{ dev: number; ino: number }>;
  const mirror: JournalMirror = journalMirror(recovered.state);

  try {
    const info = await handle.stat();
    ownStat = { dev: info.dev, ino: info.ino };
    offset = await writeSegmentStart(handle, generation, nonce, owner, recovered.state, Date.now());
    await syncDirectory(directory);
    for (const oldGeneration of recovered.sourceGenerations) {
      await unlink(segmentPath(directory, oldGeneration)).catch((error: unknown) => {
        if (error instanceof Error && 'code' in error && error.code === 'ENOENT') return;
        throw error;
      });
    }
    if (recovered.sourceGenerations.length > 0) await syncDirectory(directory);
  } catch (error) {
    await handle.close();
    throw error;
  }

  const verifyFence = async (): Promise<void> => {
    if (fencing === 'next-only-check') {
      if (await pathExists(segmentPath(directory, generation + 1))) {
        fenced = true;
        throw new FencedWriterError(generation);
      }
      return;
    }
    const [generations, currentStat] = await Promise.all([listGenerations(directory), statIfPresent(nextPath)]);
    const superseded = generations.some((entry) => entry > generation);
    const missingOrReplaced = currentStat === undefined || currentStat.dev !== ownStat.dev || currentStat.ino !== ownStat.ino;
    if (superseded || missingOrReplaced) {
      fenced = true;
      throw new FencedWriterError(generation);
    }
  };

  const commitRecords = async (records: readonly JournalRecord[]): Promise<number> => {
    if (fenced) throw new FencedWriterError(generation);
    if (closed) throw new Error('Journal writer is closed');
    const epoch = mirror.state().epoch;
    for (const record of records) mirror.apply(record);
    batch += 1;
    const frame = encodeFrame({ nonce, batch, epoch, time: Date.now(), records });

    if (fencing === 'pre-sync-check') {
      await verifyFence();
      await hooks?.beforeWrite?.();
      await handle.write(frame, 0, frame.length, offset);
      offset += frame.length;
      await hooks?.afterWrite?.();
      await handle.datasync();
      await hooks?.afterSync?.();
      return batch;
    }

    await hooks?.beforeWrite?.();
    await handle.write(frame, 0, frame.length, offset);
    offset += frame.length;
    await hooks?.afterWrite?.();
    await handle.datasync();
    await hooks?.afterSync?.();
    await verifyFence();
    return batch;
  };

  return {
    generation,
    recoveredTail: recovered.tail,
    state: () => mirror.state(),
    async appendPublication(messageId, topic, payload, qos = 1) {
      const sequence = mirror.state().nextSequence;
      const publication = makePublication(topic, payload, qos);
      const writtenBatch = await commitRecords([{ kind: 'publication', sequence, messageId, publication }]);
      return { sequence, batch: writtenBatch };
    },
    async writeTornPublication(messageId, topic, payload, cutBytes) {
      if (fenced) throw new FencedWriterError(generation);
      if (closed) throw new Error('Journal writer is closed');
      const current = mirror.state();
      const publication = makePublication(topic, payload, 1);
      const frame = encodeFrame({
        nonce,
        batch: batch + 1,
        epoch: current.epoch,
        time: Date.now(),
        records: [{ kind: 'publication', sequence: current.nextSequence, messageId, publication }],
      });
      const partial = frame.subarray(0, Math.max(1, Math.min(cutBytes, frame.length - 1)));
      await handle.write(partial, 0, partial.length, offset);
      offset += partial.length;
    },
    async close() {
      if (closed) return;
      try {
        if (!fenced) await commitRecords([{ kind: 'closed' }]);
      } finally {
        closed = true;
        await handle.close();
      }
    },
  };
}

interface WorkerConfig {
  readonly scenario: 'commit-and-wait' | 'torn-tail-and-wait' | 'ambiguous-commit-and-wait' | 'writer-a-race' | 'writer-b-race';
  readonly directory: string;
  readonly clientId: string;
  readonly broker: string;
  readonly fencing?: FencingMode;
  readonly count?: number;
  readonly pauseAt?: 'beforeWrite' | 'afterSync' | 'afterRead' | 'afterFence';
}

function sendIpc(message: Readonly<Record<string, unknown>>): void {
  process.send?.(message);
}

async function waitForCommand(expected: string): Promise<void> {
  await new Promise<void>((resolve) => {
    const onMessage = (message: unknown): void => {
      if (typeof message === 'object' && message !== null && 'command' in message && message.command === expected) {
        process.off('message', onMessage);
        resolve();
      }
    };
    process.on('message', onMessage);
  });
}

function parseWorkerConfig(raw: string): WorkerConfig {
  const parsed: unknown = JSON.parse(raw);
  if (typeof parsed !== 'object' || parsed === null) throw new Error('Expected JSON object worker config');
  const scenario = 'scenario' in parsed ? parsed.scenario : undefined;
  const directory = 'directory' in parsed ? parsed.directory : undefined;
  const clientId = 'clientId' in parsed ? parsed.clientId : undefined;
  const broker = 'broker' in parsed ? parsed.broker : undefined;
  const fencing = 'fencing' in parsed ? parsed.fencing : undefined;
  const count = 'count' in parsed ? parsed.count : undefined;
  const pauseAt = 'pauseAt' in parsed ? parsed.pauseAt : undefined;
  if (
    scenario !== 'commit-and-wait' &&
    scenario !== 'torn-tail-and-wait' &&
    scenario !== 'ambiguous-commit-and-wait' &&
    scenario !== 'writer-a-race' &&
    scenario !== 'writer-b-race'
  )
    throw new Error('Unknown worker scenario');
  if (typeof directory !== 'string' || typeof clientId !== 'string' || typeof broker !== 'string')
    throw new Error('Worker config requires directory, clientId and broker');
  const mode: FencingMode | undefined =
    fencing === 'strict' || fencing === 'read-before-fence' || fencing === 'pre-sync-check' || fencing === 'next-only-check'
      ? fencing
      : undefined;
  const pause: WorkerConfig['pauseAt'] =
    pauseAt === 'beforeWrite' || pauseAt === 'afterSync' || pauseAt === 'afterRead' || pauseAt === 'afterFence'
      ? pauseAt
      : undefined;
  return {
    scenario,
    directory,
    clientId,
    broker,
    ...(mode === undefined ? {} : { fencing: mode }),
    ...(typeof count === 'number' ? { count } : {}),
    ...(pause === undefined ? {} : { pauseAt: pause }),
  };
}

async function runWorker(config: Readonly<WorkerConfig>): Promise<void> {
  const { scenario, directory, clientId, broker, fencing = 'strict', count = 1, pauseAt } = config;
  const encoder = new TextEncoder();

  if (scenario === 'commit-and-wait') {
    const writer = await openJournal({ directory, clientId, broker, fencing });
    const sequences: number[] = [];
    for (let index = 1; index <= count; index += 1) {
      const result = await writer.appendPublication(index, 'orders/' + String(index), encoder.encode('payload-' + String(index)));
      sequences.push(result.sequence);
    }
    sendIpc({ event: 'committed', generation: writer.generation, sequences });
    await waitForCommand('exit');
    await writer.close();
    return;
  }

  if (scenario === 'torn-tail-and-wait') {
    const writer = await openJournal({ directory, clientId, broker, fencing });
    const first = await writer.appendPublication(1, 'orders/1', encoder.encode('acked-1'));
    await writer.writeTornPublication(2, 'orders/2', encoder.encode('unacked-torn-2'), 24);
    sendIpc({ event: 'torn-written', generation: writer.generation, ackedSequence: first.sequence });
    await waitForCommand('exit');
    await writer.close();
    return;
  }

  if (scenario === 'ambiguous-commit-and-wait') {
    let pauseNext = false;
    const writer = await openJournal({
      directory,
      clientId,
      broker,
      fencing,
      hooks: {
        async afterWrite() {
          if (!pauseNext) return;
          sendIpc({ event: 'in-flight' });
          await waitForCommand('continue');
        },
      },
    });
    const first = await writer.appendPublication(1, 'orders/1', encoder.encode('acked-1'));
    sendIpc({ event: 'acked', generation: writer.generation, ackedSequence: first.sequence });
    pauseNext = true;
    await writer.appendPublication(2, 'orders/2', encoder.encode('ambiguous-2'));
    sendIpc({ event: 'second-acked' });
    await writer.close();
    return;
  }

  if (scenario === 'writer-a-race') {
    let armPause = false;
    const pauseHook = async (): Promise<void> => {
      if (!armPause) return;
      sendIpc({ event: 'paused' });
      await waitForCommand('resume');
    };
    const writer = await openJournal({
      directory,
      clientId,
      broker,
      fencing,
      hooks: {
        ...(pauseAt === 'beforeWrite' ? { beforeWrite: pauseHook } : {}),
        ...(pauseAt === 'afterSync' ? { afterSync: pauseHook } : {}),
      },
    });
    const first = await writer.appendPublication(1, 'orders/1', encoder.encode('batch-1'));
    sendIpc({ event: 'ready', generation: writer.generation, sequence: first.sequence });
    await waitForCommand('commit-second');
    armPause = true;
    try {
      const second = await writer.appendPublication(2, 'orders/2', encoder.encode('batch-2'));
      sendIpc({ event: 'result', outcome: 'acked', sequence: second.sequence });
    } catch (error) {
      sendIpc({
        event: 'result',
        outcome: error instanceof FencedWriterError ? 'fenced' : 'error',
        message: error instanceof Error ? error.message : String(error),
      });
    }
    await waitForCommand('try-third');
    armPause = false;
    try {
      await writer.appendPublication(3, 'orders/3', encoder.encode('batch-3'));
      sendIpc({ event: 'third-result', outcome: 'acked' });
    } catch (error) {
      sendIpc({
        event: 'third-result',
        outcome: error instanceof FencedWriterError ? 'fenced' : 'error',
      });
    }
    await waitForCommand('exit');
    return;
  }

  const pauseHook = async (): Promise<void> => {
    sendIpc({ event: 'paused' });
    await waitForCommand('resume');
  };
  const writer = await openJournal({
    directory,
    clientId,
    broker,
    fencing,
    hooks: {
      ...(pauseAt === 'afterRead' ? { afterRead: pauseHook } : {}),
      ...(pauseAt === 'afterFence' ? { afterFence: pauseHook } : {}),
    },
  });
  sendIpc({
    event: 'published',
    generation: writer.generation,
    recoveredTail: writer.recoveredTail,
    sequences: writer.state().publications.map((entry) => entry.sequence),
  });
  await waitForCommand('exit');
  await writer.close();
}

if (import.meta.main) {
  const arg = process.argv[2];
  if (arg === undefined) throw new Error('Expected worker config JSON argument');
  await runWorker(parseWorkerConfig(arg));
}
