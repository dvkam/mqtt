import { spawn, type ChildProcess } from 'node:child_process';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { afterEach, describe, expect, test } from 'vitest';
import { emptyJournalState, encodeFrame, encodeSegmentStart, recoverSegment, segmentNonceBytes } from '../src/journalFormat.js';
import { openJournal, type FencingMode } from './experiments/journal-fencing.js';

const workerPath = fileURLToPath(new URL('./experiments/journal-fencing.ts', import.meta.url));
const tsResolveHook =
  'data:text/javascript,' +
  encodeURIComponent(
    "import { registerHooks } from 'node:module';\n" +
      'registerHooks({\n' +
      '  resolve(specifier, context, nextResolve) {\n' +
      '    try {\n' +
      '      return nextResolve(specifier, context);\n' +
      '    } catch (error) {\n' +
      "      if (specifier.startsWith('.') && specifier.endsWith('.js')) {\n" +
      "        return nextResolve(specifier.slice(0, -3) + '.ts', context);\n" +
      '      }\n' +
      '      throw error;\n' +
      '    }\n' +
      '  },\n' +
      '});\n',
  );
const tempDirs: string[] = [];
const activeChildren: ChildProcess[] = [];

async function makeTempDir(): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), 'mqtt-journal-fencing-'));
  tempDirs.push(dir);
  return dir;
}

interface WorkerHandle {
  readonly child: ChildProcess;
  readonly nextEvent: (timeoutMs?: number) => Promise<Readonly<Record<string, unknown>>>;
  readonly sendCommand: (command: string) => void;
  readonly killHard: () => Promise<NodeJS.Signals | null>;
  readonly waitExit: () => Promise<number | null>;
}

function isRecord(value: unknown): value is Readonly<Record<string, unknown>> {
  return typeof value === 'object' && value !== null;
}

function spawnWorker(config: Readonly<Record<string, unknown>>): WorkerHandle {
  const child = spawn(process.execPath, ['--import', tsResolveHook, workerPath, JSON.stringify(config)], {
    stdio: ['ignore', 'pipe', 'pipe', 'ipc'],
  });
  activeChildren.push(child);
  const queue: Readonly<Record<string, unknown>>[] = [];
  const waiters: ((event: Readonly<Record<string, unknown>>) => void)[] = [];
  let stderr = '';
  child.stderr?.setEncoding('utf8').on('data', (chunk: string) => {
    stderr += chunk;
  });
  child.on('message', (message: unknown) => {
    if (!isRecord(message)) return;
    const waiter = waiters.shift();
    if (waiter !== undefined) waiter(message);
    else queue.push(message);
  });
  const exited = new Promise<Readonly<{ code: number | null; signal: NodeJS.Signals | null }>>((resolve, reject) => {
    child.on('error', reject);
    child.on('exit', (code, signal) => {
      resolve({ code, signal });
    });
  });

  return {
    child,
    async nextEvent(timeoutMs = 10_000) {
      const queued = queue.shift();
      if (queued !== undefined) return queued;
      return new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          reject(new Error('Timed out waiting for worker IPC event. stderr: ' + stderr));
        }, timeoutMs);
        waiters.push((event) => {
          clearTimeout(timer);
          resolve(event);
        });
        void exited.then(({ code, signal }) => {
          if (waiters.length > 0) {
            clearTimeout(timer);
            reject(
              new Error(
                'Worker exited before sending IPC event (code=' +
                  String(code) +
                  ', signal=' +
                  String(signal) +
                  '). stderr: ' +
                  stderr,
              ),
            );
          }
        });
      });
    },
    sendCommand(command) {
      child.send({ command });
    },
    async killHard() {
      child.kill('SIGKILL');
      const { signal } = await exited;
      return signal;
    },
    async waitExit() {
      const { code } = await exited;
      return code;
    },
  };
}

afterEach(async () => {
  for (const child of activeChildren.splice(0)) {
    if (child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
  }
  for (const dir of tempDirs.splice(0)) {
    await rm(dir, { recursive: true, force: true });
  }
});

test('recoverSegment drops a torn tail while preserving acknowledged batches on every platform', () => {
  const nonce = Uint8Array.of(1, 2, 3, 4, 5, 6, 7, 8);
  const owner = { processId: 42, uptime: 100, host: 'host', token: 'tok' };
  const start = encodeSegmentStart(1, nonce, owner, emptyJournalState('c1', 'broker'), 1000);
  const payload = new TextEncoder().encode('acked');
  const frame2 = encodeFrame({
    nonce,
    batch: 2,
    epoch: 0,
    time: 1001,
    records: [
      {
        kind: 'publication',
        sequence: 0,
        messageId: 1,
        publication: {
          topic: 'orders/1',
          payload,
          payloadBytes: payload.length,
          retain: false,
          properties: undefined,
          propertyBytes: 1,
        },
      },
    ],
  });
  const frame3 = encodeFrame({
    nonce,
    batch: 3,
    epoch: 0,
    time: 1002,
    records: [
      {
        kind: 'publication',
        sequence: 1,
        messageId: 2,
        publication: {
          topic: 'orders/2',
          payload,
          payloadBytes: payload.length,
          retain: false,
          properties: undefined,
          propertyBytes: 1,
        },
      },
    ],
  });
  const torn = frame3.subarray(0, 20);
  const segment = new Uint8Array(start.length + frame2.length + torn.length);
  segment.set(start, 0);
  segment.set(frame2, start.length);
  segment.set(torn, start.length + frame2.length);
  expect(segmentNonceBytes).toBe(8);
  const recovered = recoverSegment(segment, 1);
  expect(recovered.outcome).toBe('recovered');
  if (recovered.outcome !== 'recovered') return;
  expect(recovered.tail).toBe('torn');
  expect(recovered.state.publications.map((entry) => entry.sequence)).toEqual([0]);
});

// Local Linux POSIX verification only. Windows (`fsync(dir)` fails and open-file `unlink` returns EBUSY), macOS
// (`F_FULLFSYNC` unavailable via `fs/promises`), NFS/network filesystems, and physical power loss are not verified.
describe.runIf(process.platform === 'linux')('local Linux process-restart and competing-writer fencing', () => {
  test('acknowledged durable commits survive SIGKILL across real process restart', async () => {
    const directory = await makeTempDir();
    const worker = spawnWorker({
      scenario: 'commit-and-wait',
      directory,
      clientId: 'client-linux-1',
      broker: 'broker-a',
      fencing: 'strict',
      count: 3,
    });
    const committed = await worker.nextEvent();
    expect(committed['event']).toBe('committed');
    expect(committed['sequences']).toEqual([0, 1, 2]);

    const signal = await worker.killHard();
    expect(signal).toBe('SIGKILL');

    const reopened = await openJournal({ directory, clientId: 'client-linux-1', broker: 'broker-a', fencing: 'strict' });
    try {
      expect(reopened.generation).toBe(2);
      expect(reopened.recoveredTail).toBe('clean');
      const publications = reopened.state().publications;
      expect(publications.map((entry) => [entry.sequence, entry.messageId, entry.publication.topic])).toEqual([
        [0, 1, 'orders/1'],
        [1, 2, 'orders/2'],
        [2, 3, 'orders/3'],
      ]);
      expect(new TextDecoder().decode(publications[2]?.publication.payload)).toBe('payload-3');
    } finally {
      await reopened.close();
    }
  });

  test('distinguishes acknowledged commit from torn unacknowledged write after SIGKILL', async () => {
    const directory = await makeTempDir();
    const worker = spawnWorker({
      scenario: 'torn-tail-and-wait',
      directory,
      clientId: 'client-linux-2',
      broker: 'broker-a',
      fencing: 'strict',
    });
    const torn = await worker.nextEvent();
    expect(torn['event']).toBe('torn-written');
    expect(torn['ackedSequence']).toBe(0);

    expect(await worker.killHard()).toBe('SIGKILL');

    const reopened = await openJournal({ directory, clientId: 'client-linux-2', broker: 'broker-a', fencing: 'strict' });
    try {
      expect(reopened.recoveredTail).toBe('torn');
      expect(reopened.state().publications.map((entry) => entry.sequence)).toEqual([0]);
    } finally {
      await reopened.close();
    }
  });

  test('distinguishes acknowledged commit from unacknowledged full-frame write killed before fdatasync under same kernel', async () => {
    const directory = await makeTempDir();
    const worker = spawnWorker({
      scenario: 'ambiguous-commit-and-wait',
      directory,
      clientId: 'client-linux-3',
      broker: 'broker-a',
      fencing: 'strict',
    });
    const acked = await worker.nextEvent();
    expect(acked['event']).toBe('acked');
    expect(acked['ackedSequence']).toBe(0);

    const inFlight = await worker.nextEvent();
    expect(inFlight['event']).toBe('in-flight');

    // Kill after write() returned and before fdatasync()/ack. Under the same running Linux kernel, the complete frame
    // remains in the page cache even though it was never acknowledged; SIGKILL tests process restart, not power loss.
    expect(await worker.killHard()).toBe('SIGKILL');

    const reopened = await openJournal({ directory, clientId: 'client-linux-3', broker: 'broker-a', fencing: 'strict' });
    try {
      expect(reopened.recoveredTail).toBe('clean');
      expect(reopened.state().publications.map((entry) => entry.sequence)).toEqual([0, 1]);
    } finally {
      await reopened.close();
    }
  });

  test('pre-fix evidence: read-before-fence loses an acknowledged commit from Writer A', async () => {
    const directory = await makeTempDir();
    const writerA = spawnWorker({
      scenario: 'writer-a-race',
      directory,
      clientId: 'client-race-1',
      broker: 'broker-a',
      fencing: 'strict',
    });
    expect((await writerA.nextEvent())['event']).toBe('ready');

    const mode: FencingMode = 'read-before-fence';
    const writerB = spawnWorker({
      scenario: 'writer-b-race',
      directory,
      clientId: 'client-race-1',
      broker: 'broker-a',
      fencing: mode,
      pauseAt: 'afterRead',
    });
    // Writer B reads G at sequence [0] BEFORE creating G+1.
    expect((await writerB.nextEvent())['event']).toBe('paused');

    // Writer A commits and acknowledges sequence 1 while G+1 still does not exist.
    writerA.sendCommand('commit-second');
    const aResult = await writerA.nextEvent();
    expect(aResult['event']).toBe('result');
    expect(aResult['outcome']).toBe('acked');
    expect(aResult['sequence']).toBe(1);

    // Writer B now creates G+1 from its stale snapshot [0] and unlinks G.
    writerB.sendCommand('resume');
    const bPublished = await writerB.nextEvent();
    expect(bPublished['event']).toBe('published');
    // Competing-writer loss detected: sequence 1 was acknowledged by Writer A but is missing from G+1!
    expect(bPublished['sequences']).toEqual([0]);

    writerA.sendCommand('try-third');
    await writerA.nextEvent();
    writerA.sendCommand('exit');
    writerB.sendCommand('exit');
    await Promise.all([writerA.waitExit(), writerB.waitExit()]);
  });

  test('pre-fix evidence: pre-sync-check lets Writer A acknowledge a commit absent from G+1', async () => {
    const directory = await makeTempDir();
    const writerA = spawnWorker({
      scenario: 'writer-a-race',
      directory,
      clientId: 'client-race-2',
      broker: 'broker-a',
      fencing: 'pre-sync-check',
      pauseAt: 'beforeWrite',
    });
    expect((await writerA.nextEvent())['event']).toBe('ready');

    // Writer A checks for G+1 BEFORE writing batch 2, sees none, then pauses before write/fdatasync.
    writerA.sendCommand('commit-second');
    expect((await writerA.nextEvent())['event']).toBe('paused');

    // Writer B takes over G+1 from snapshot [0] and unlinks G.
    const writerB = spawnWorker({
      scenario: 'writer-b-race',
      directory,
      clientId: 'client-race-2',
      broker: 'broker-a',
      fencing: 'strict',
    });
    const bPublished = await writerB.nextEvent();
    expect(bPublished['event']).toBe('published');
    expect(bPublished['sequences']).toEqual([0]);

    // Writer A finishes write + fdatasync on its unlinked fd for G and falsely acknowledges sequence 1!
    writerA.sendCommand('resume');
    const aResult = await writerA.nextEvent();
    expect(aResult['event']).toBe('result');
    expect(aResult['outcome']).toBe('acked');
    expect(aResult['sequence']).toBe(1);

    // Competing-writer loss detected: reopening the directory shows only sequence [0].
    writerB.sendCommand('exit');
    await writerB.waitExit();
    const reopened = await openJournal({ directory, clientId: 'client-race-2', broker: 'broker-a', fencing: 'strict' });
    try {
      expect(reopened.state().publications.map((entry) => entry.sequence)).toEqual([0]);
    } finally {
      await reopened.close();
    }
    writerA.sendCommand('try-third');
    await writerA.nextEvent();
    writerA.sendCommand('exit');
    await writerA.waitExit();
  });

  test('pre-fix evidence: next-only-check lets stalled Writer A falsely acknowledge after A->B->C deletes G+1', async () => {
    const directory = await makeTempDir();
    const writerA = spawnWorker({
      scenario: 'writer-a-race',
      directory,
      clientId: 'client-abc-bug',
      broker: 'broker-a',
      fencing: 'next-only-check',
      pauseAt: 'beforeWrite',
    });
    expect((await writerA.nextEvent())['event']).toBe('ready');

    // Writer A pauses before writing sequence 1 on G (generation 1).
    writerA.sendCommand('commit-second');
    expect((await writerA.nextEvent())['event']).toBe('paused');

    // Writer B takes over generation 2 (G+1) with exact [0] and unlinks generation 1 (G).
    const writerB = spawnWorker({
      scenario: 'writer-b-race',
      directory,
      clientId: 'client-abc-bug',
      broker: 'broker-a',
      fencing: 'strict',
    });
    const bPublished = await writerB.nextEvent();
    expect(bPublished['generation']).toBe(2);
    expect(bPublished['sequences']).toEqual([0]);
    writerB.sendCommand('exit');
    await writerB.waitExit();

    // Writer C takes over generation 3 (G+2) with exact [0] and unlinks generation 2 (G+1).
    const writerC = spawnWorker({
      scenario: 'writer-b-race',
      directory,
      clientId: 'client-abc-bug',
      broker: 'broker-a',
      fencing: 'strict',
    });
    const cPublished = await writerC.nextEvent();
    expect(cPublished['generation']).toBe(3);
    expect(cPublished['sequences']).toEqual([0]);

    // Writer A resumes, writes to unlinked G, checks only G+1 (already deleted by C), and falsely acknowledges!
    writerA.sendCommand('resume');
    const aResult = await writerA.nextEvent();
    expect(aResult['event']).toBe('result');
    expect(aResult['outcome']).toBe('acked');
    expect(aResult['sequence']).toBe(1);

    writerC.sendCommand('exit');
    await writerC.waitExit();
    const reopened = await openJournal({
      directory,
      clientId: 'client-abc-bug',
      broker: 'broker-a',
      fencing: 'strict',
    });
    try {
      expect(reopened.generation).toBe(4);
      expect(reopened.state().publications.map((entry) => entry.sequence)).toEqual([0]);
    } finally {
      await reopened.close();
    }
    writerA.sendCommand('try-third');
    await writerA.nextEvent();
    writerA.sendCommand('exit');
    await writerA.waitExit();
  });

  test('corrected strict fencing: A->B->C predecessor deletion still fences stalled Writer A', async () => {
    const directory = await makeTempDir();
    const writerA = spawnWorker({
      scenario: 'writer-a-race',
      directory,
      clientId: 'client-abc-fix',
      broker: 'broker-a',
      fencing: 'strict',
      pauseAt: 'beforeWrite',
    });
    expect((await writerA.nextEvent())['event']).toBe('ready');

    writerA.sendCommand('commit-second');
    expect((await writerA.nextEvent())['event']).toBe('paused');

    const writerB = spawnWorker({
      scenario: 'writer-b-race',
      directory,
      clientId: 'client-abc-fix',
      broker: 'broker-a',
      fencing: 'strict',
    });
    const bPublished = await writerB.nextEvent();
    expect(bPublished['generation']).toBe(2);
    expect(bPublished['sequences']).toEqual([0]);
    writerB.sendCommand('exit');
    await writerB.waitExit();

    const writerC = spawnWorker({
      scenario: 'writer-b-race',
      directory,
      clientId: 'client-abc-fix',
      broker: 'broker-a',
      fencing: 'strict',
    });
    const cPublished = await writerC.nextEvent();
    expect(cPublished['generation']).toBe(3);
    expect(cPublished['sequences']).toEqual([0]);

    // Writer A resumes after G+1 was deleted by C; monotonic verifyFence sees G missing and G+2 > G -> fenced.
    writerA.sendCommand('resume');
    const aResult = await writerA.nextEvent();
    expect(aResult['event']).toBe('result');
    expect(aResult['outcome']).toBe('fenced');

    writerA.sendCommand('try-third');
    const thirdResult = await writerA.nextEvent();
    expect(thirdResult['event']).toBe('third-result');
    expect(thirdResult['outcome']).toBe('fenced');

    writerA.sendCommand('exit');
    writerC.sendCommand('exit');
    await Promise.all([writerA.waitExit(), writerC.waitExit()]);
  });

  test('corrected strict fencing: raced unconfirmed write with takeover BEFORE write recovers exact [0] and fences A', async () => {
    const directory = await makeTempDir();
    const writerA = spawnWorker({
      scenario: 'writer-a-race',
      directory,
      clientId: 'client-race-before-write',
      broker: 'broker-a',
      fencing: 'strict',
      pauseAt: 'beforeWrite',
    });
    expect((await writerA.nextEvent())['event']).toBe('ready');

    // Writer A pauses before writing sequence 1 onto G.
    writerA.sendCommand('commit-second');
    expect((await writerA.nextEvent())['event']).toBe('paused');

    // Writer B fences G+1 and reads G before sequence 1 is written -> exact recovered sequence [0].
    const writerB = spawnWorker({
      scenario: 'writer-b-race',
      directory,
      clientId: 'client-race-before-write',
      broker: 'broker-a',
      fencing: 'strict',
    });
    const bPublished = await writerB.nextEvent();
    expect(bPublished['event']).toBe('published');
    expect(bPublished['generation']).toBe(2);
    expect(bPublished['sequences']).toEqual([0]);

    // Writer A writes/syncs to its unlinked fd for G, hits post-sync verifyFence, and rejects as fenced.
    writerA.sendCommand('resume');
    const aResult = await writerA.nextEvent();
    expect(aResult['event']).toBe('result');
    expect(aResult['outcome']).toBe('fenced');

    writerA.sendCommand('try-third');
    const thirdResult = await writerA.nextEvent();
    expect(thirdResult['event']).toBe('third-result');
    expect(thirdResult['outcome']).toBe('fenced');

    writerA.sendCommand('exit');
    writerB.sendCommand('exit');
    await Promise.all([writerA.waitExit(), writerB.waitExit()]);
  });

  test('corrected strict fencing: raced unconfirmed write with takeover AFTER sync recovers exact [0, 1] and fences A', async () => {
    const directory = await makeTempDir();
    const writerA = spawnWorker({
      scenario: 'writer-a-race',
      directory,
      clientId: 'client-race-3',
      broker: 'broker-a',
      fencing: 'strict',
      pauseAt: 'afterSync',
    });
    expect((await writerA.nextEvent())['event']).toBe('ready');

    // Writer A writes + fdatasyncs sequence 1 on G, then pauses right before post-sync verifyFence.
    writerA.sendCommand('commit-second');
    expect((await writerA.nextEvent())['event']).toBe('paused');

    // Writer B fences G+1 (O_CREAT|O_EXCL + fsync dir) BEFORE reading G, then publishes G+1 with exact [0, 1].
    const writerB = spawnWorker({
      scenario: 'writer-b-race',
      directory,
      clientId: 'client-race-3',
      broker: 'broker-a',
      fencing: 'strict',
    });
    const bPublished = await writerB.nextEvent();
    expect(bPublished['event']).toBe('published');
    expect(bPublished['generation']).toBe(2);
    expect(bPublished['sequences']).toEqual([0, 1]);

    // Writer A resumes post-sync verifyFence, sees G+1, and rejects as fenced (never falsely acknowledges).
    writerA.sendCommand('resume');
    const aResult = await writerA.nextEvent();
    expect(aResult['event']).toBe('result');
    expect(aResult['outcome']).toBe('fenced');

    // Once fenced, Writer A rejects every later commit attempt too.
    writerA.sendCommand('try-third');
    const thirdResult = await writerA.nextEvent();
    expect(thirdResult['event']).toBe('third-result');
    expect(thirdResult['outcome']).toBe('fenced');

    writerA.sendCommand('exit');
    writerB.sendCommand('exit');
    await Promise.all([writerA.waitExit(), writerB.waitExit()]);
  });

  test('simultaneous openers racing on G+1: exactly one wins O_CREAT|O_EXCL and the loser fails with EEXIST', async () => {
    const directory = await makeTempDir();
    const initial = await openJournal({
      directory,
      clientId: 'client-concurrent-open',
      broker: 'broker-a',
      fencing: 'strict',
    });
    await initial.appendPublication(1, 'orders/1', new TextEncoder().encode('seed'));
    await initial.close();

    const [first, second] = await Promise.allSettled([
      openJournal({ directory, clientId: 'client-concurrent-open', broker: 'broker-a', fencing: 'strict' }),
      openJournal({ directory, clientId: 'client-concurrent-open', broker: 'broker-a', fencing: 'strict' }),
    ]);

    const winners = [];
    const reasons: unknown[] = [];
    for (const result of [first, second]) {
      if (result.status === 'fulfilled') winners.push(result.value);
      else reasons.push(result.reason);
    }
    expect(winners).toHaveLength(1);
    expect(reasons).toHaveLength(1);
    const reason = reasons[0];
    expect(reason instanceof Error && 'code' in reason && reason.code === 'EEXIST').toBe(true);
    const winner = winners[0];
    expect(winner?.generation).toBe(2);
    expect(winner?.state().publications.map((entry) => entry.sequence)).toEqual([0]);
    await winner?.close();
  });

  test('corrected strict fencing: Writer A acknowledged commit before B fences always survives into G+1', async () => {
    const directory = await makeTempDir();
    const writerA = spawnWorker({
      scenario: 'writer-a-race',
      directory,
      clientId: 'client-race-4',
      broker: 'broker-a',
      fencing: 'strict',
    });
    expect((await writerA.nextEvent())['event']).toBe('ready');

    // Writer A writes, syncs, passes verifyFence, and acknowledges sequence 1 BEFORE Writer B starts.
    writerA.sendCommand('commit-second');
    const aResult = await writerA.nextEvent();
    expect(aResult['event']).toBe('result');
    expect(aResult['outcome']).toBe('acked');
    expect(aResult['sequence']).toBe(1);

    // Writer B now fences G+1 before reading G -> MUST recover both sequence 0 and sequence 1.
    const writerB = spawnWorker({
      scenario: 'writer-b-race',
      directory,
      clientId: 'client-race-4',
      broker: 'broker-a',
      fencing: 'strict',
    });
    const bPublished = await writerB.nextEvent();
    expect(bPublished['event']).toBe('published');
    expect(bPublished['sequences']).toEqual([0, 1]);

    // Writer A's subsequent commit attempt sees G+1 and is fenced without mutating G+1.
    writerA.sendCommand('try-third');
    const thirdResult = await writerA.nextEvent();
    expect(thirdResult['event']).toBe('third-result');
    expect(thirdResult['outcome']).toBe('fenced');

    writerA.sendCommand('exit');
    writerB.sendCommand('exit');
    await Promise.all([writerA.waitExit(), writerB.waitExit()]);
  });
});
