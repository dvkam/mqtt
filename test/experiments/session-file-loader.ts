import { registerHooks } from 'node:module';
import { DatabaseSync } from 'node:sqlite';
import { getEnvironmentData, isMainThread } from 'node:worker_threads';

// The process tests run the TypeScript sources in a fresh Node process before the CI build step.
registerHooks({
  resolve(specifier, _context: unknown, next) {
    return next(specifier.startsWith('.') && specifier.endsWith('.js') ? specifier.slice(0, -3) + '.ts' : specifier);
  },
});

// Another thread can take the signal. Keep this thread from reaching the next SQLite or wire action in the meantime.
export function killWriter(): never {
  process.kill(process.pid, 'SIGKILL');
  Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 5000);
  throw new Error('The process survived SIGKILL');
}

// Stop inside SQLite's caller, before the worker can tell the client about the commit.
if (!isMainThread) {
  const exec: unknown = Object.getOwnPropertyDescriptor(DatabaseSync.prototype, 'exec')?.value;
  if (typeof exec !== 'function') throw new Error('Missing DatabaseSync.exec');
  let batch = 0;
  let contend = process.env['CUT'] === 'busy';
  DatabaseSync.prototype.exec = function execute(sql: string) {
    if (contend && sql.includes('locking_mode=EXCLUSIVE')) {
      contend = false;
      const path = this.location();
      if (path === null || path === '') throw new Error('Missing database');
      // Keep a reader alive through the first lock upgrade only. A retry gets the database to itself.
      using reader = new DatabaseSync(path);
      reader.exec('BEGIN; SELECT * FROM session');
      Reflect.apply(exec, this, [sql]);
      this.prepare('PRAGMA application_id').get();
      throw new Error('The competing reader failed to block the first open');
    }
    if (sql === 'COMMIT') {
      batch++;
      const barrier: unknown = getEnvironmentData('sessionFileBarrier');
      if (barrier instanceof SharedArrayBuffer) {
        const flags = new Int32Array(barrier);
        if (process.env['CUT'] === 'full') {
          // A worker exit also releases SQLite locks. Check that the store itself closed the connection first.
          if (batch === 1)
            process.once('exit', () => {
              Atomics.store(flags, 0, Number(!this.isOpen));
            });
        } else {
          Atomics.store(flags, 0, 1);
          Atomics.notify(flags, 0);
          if (Atomics.wait(flags, 1, 0, 10000) === 'timed-out') throw new Error('Parent did not release COMMIT');
        }
      }
      if (process.env['CUT'] === 'before-' + String(batch)) killWriter();
    }
    Reflect.apply(exec, this, [sql]);
    if (sql.endsWith('COMMIT') && this.prepare('PRAGMA fullfsync').get()?.['fullfsync'] !== 1)
      throw new Error('Missing fullfsync on the committing connection');
    if (sql === 'COMMIT' && (process.env['CUT'] === 'after-' + String(batch) || process.env['CUT'] === 'busy')) killWriter();
    if (sql === 'COMMIT' && (process.env['CUT'] === 'full' || process.env['CUT'] === 'publish-full'))
      Reflect.apply(exec, this, ['PRAGMA max_page_count=12']);
  };
}
