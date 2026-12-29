import { registerHooks } from 'node:module';
import { DatabaseSync } from 'node:sqlite';
import { getEnvironmentData, isMainThread } from 'node:worker_threads';

// The process tests run the TypeScript sources in a fresh Node process before the CI build step.
registerHooks({
  resolve(specifier, _context: unknown, next) {
    return next(specifier.startsWith('.') && specifier.endsWith('.js') ? specifier.slice(0, -3) + '.ts' : specifier);
  },
});

// Stop inside SQLite's caller, before the worker can tell the client about the commit.
if (!isMainThread) {
  const exec: unknown = Object.getOwnPropertyDescriptor(DatabaseSync.prototype, 'exec')?.value;
  if (typeof exec !== 'function') throw new Error('Missing DatabaseSync.exec');
  let batch = 0;
  DatabaseSync.prototype.exec = function execute(sql: string) {
    if (sql === 'COMMIT') {
      batch++;
      const barrier: unknown = getEnvironmentData('sessionFileBarrier');
      if (barrier instanceof SharedArrayBuffer) {
        const flags = new Int32Array(barrier);
        Atomics.store(flags, 0, 1);
        Atomics.notify(flags, 0);
        if (Atomics.wait(flags, 1, 0, 10000) === 'timed-out') throw new Error('Parent did not release COMMIT');
      }
      if (process.env['CUT'] === 'before-' + String(batch)) process.kill(process.pid, 'SIGKILL');
    }
    Reflect.apply(exec, this, [sql]);
    if (sql === 'COMMIT' && process.env['CUT'] === 'after-' + String(batch)) process.kill(process.pid, 'SIGKILL');
    if (sql === 'COMMIT' && process.env['CUT'] === 'full') Reflect.apply(exec, this, ['PRAGMA max_page_count=12']);
  };
}
