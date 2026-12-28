import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { expect, test } from 'vitest';

const launcher = fileURLToPath(new URL('./packed/emqx-container.sh', import.meta.url));

test.runIf(process.platform === 'linux').each(['--input-type=module', 'broker.mjs'])(
  'EMQX stops and preserves the exit status when node %s fails',
  (failure) => {
    const root = mkdtempSync(join(tmpdir(), 'mqtt-emqx-'));
    try {
      writeFileSync(
        join(root, 'docker'),
        `#!/usr/bin/env bash
echo "$*" >> "$TRACE"
case "$1" in
  run) echo container-id ;;
  port) echo 127.0.0.1:23456 ;;
  logs) echo 'Listener failed'; echo 'cookie=private' >&2 ;;
esac
`,
        { mode: 0o755 },
      );
      writeFileSync(join(root, 'node'), '#!/usr/bin/env bash\nif [[ "$1" == "$FAILURE" ]]; then exit 23; fi\n', { mode: 0o755 });
      const trace = join(root, 'trace');
      const result = spawnSync('bash', [launcher, root], {
        env: { ...process.env, PATH: root + ':' + process.env['PATH'], TRACE: trace, FAILURE: failure },
        encoding: 'utf8',
        timeout: 5000,
      });
      expect(result.status).toBe(23);
      expect(result.stderr.includes('Listener failed')).toBe(failure === '--input-type=module');
      expect(result.stderr).not.toContain('private');
      const commands = readFileSync(trace, 'utf8').trimEnd().split('\n');
      expect(commands.find((command) => command.startsWith('run '))).toMatch(
        /^run .*127\.0\.0\.1::1883 .*127\.0\.0\.1::8083 emqx\/emqx@sha256:[a-f0-9]{64}$/,
      );
      expect(commands.at(-1)).toBe('rm -f container-id');
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  },
);
