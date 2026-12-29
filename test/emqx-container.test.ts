import { spawnSync } from 'node:child_process';
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { expect, test } from 'vitest';

const launcher = fileURLToPath(new URL('./packed/emqx-container.sh', import.meta.url));

test.runIf(process.platform === 'linux').each(['--input-type=module', 'broker.mjs', 'scram.mjs', 'emqx-restart.ts', 'chromium'])(
  'the launcher waits for EMQX to finish startup and cleans up when node %s fails',
  (failure) => {
    const root = mkdtempSync(join(tmpdir(), 'mqtt-emqx-'));
    try {
      writeFileSync(
        join(root, 'docker'),
        `#!/usr/bin/env bash
echo "$*" >> "$TRACE"
case "$1" in
  run) echo container-id ;;
  restart) rm "$TRACE.ready" ;;
  inspect) echo 2026-01-01T12:00:00Z ;;
  port) echo 127.0.0.1:23456 ;;
  logs)
    if [[ "$2" == --tail ]]; then
      echo 'Listener failed'
      echo 'cookie=private' >&2
    elif [[ "$2" != --since || "$3" != 2026-01-01T12:00:00Z ]]; then
      exit 1
    elif [[ -e "$TRACE.listener" ]]; then
      echo 'EMQX Enterprise 6.1.1 is running now!'
      touch "$TRACE.ready"
    else
      echo 'Listener tcp:default on 0.0.0.0:1883 started.'
      touch "$TRACE.listener"
    fi
    ;;
esac
`,
        { mode: 0o755 },
      );
      writeFileSync(
        join(root, 'node'),
        `#!/usr/bin/env bash
[[ -e "$TRACE.ready" ]] || exit 97
if [[ "$FAILURE" == chromium ]]; then
  if [[ "$1" == */websocket-session-check.ts && "$2" == "$PWD" && "$3" == ws://127.0.0.1:23456/mqtt && "$4" == chromium ]]; then exit 23; fi
elif [[ "$1" == emqx-restart.ts ]]; then
  port=$(bash "$2" --restart "$3") || exit 98
  [[ -e "$TRACE.ready" && "$port" == 127.0.0.1:23456 ]] || exit 99
  exit 23
elif [[ "$1" == "$FAILURE" ]]; then exit 23; fi
`,
        { mode: 0o755 },
      );
      const trace = join(root, 'trace');
      const result = spawnSync('bash', [launcher, root], {
        env: {
          ...process.env,
          PATH: root + ':' + process.env['PATH'],
          TRACE: trace,
          FAILURE: failure,
          MQTT_TEST_CHROMIUM: failure === 'chromium' ? '1' : '0',
        },
        encoding: 'utf8',
        timeout: 5000,
      });
      expect(result.status).toBe(23);
      expect(result.stderr).toContain('Listener failed');
      expect(result.stderr).not.toContain('private');
      const commands = readFileSync(trace, 'utf8').trimEnd().split('\n');
      expect(commands.find((command) => command.startsWith('run '))).toMatch(
        /^run .*127\.0\.0\.1::1883 .*127\.0\.0\.1::8083 .*127\.0\.0\.1::18083 emqx\/emqx@sha256:[a-f0-9]{64}$/,
      );
      expect(commands.includes('restart --timeout 5 container-id')).toBe(failure === 'emqx-restart.ts');
      expect(commands.at(-1)).toBe('rm -f container-id');
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  },
);
