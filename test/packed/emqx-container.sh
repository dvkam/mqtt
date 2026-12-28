#!/usr/bin/env bash
set -euo pipefail
image=emqx/emqx@sha256:321816097adec308ef3836bca578f0b909e134ca8bb0fffe72c32920c8f2b39c
if [[ ${1:-} == --image ]]; then
  echo "$image"
  exit 0
fi
cd "${1:?Pass the installed consumer directory}"
echo "Starting EMQX 6.1.1 from $image."
broker=$(docker run -d --memory 1500m --cpus=2 -p 127.0.0.1::1883 -p 127.0.0.1::8083 "$image")
trap 'docker rm -f "$broker" >/dev/null' EXIT
trap 'exit 1' INT TERM
startup_failure() {
  echo 'EMQX did not accept both MQTT connections. The broker logged the following lines.' >&2
  docker logs --tail 60 "$broker" 2>&1 | grep -Eiv 'cookie|password|token|secret|credential' >&2 || true
}
trap startup_failure ERR
tcp=$(docker port "$broker" 1883/tcp)
ws=$(docker port "$broker" 8083/tcp)
export MQTT_TEST_PORT="${tcp##*:}"

# Docker can accept TCP before the broker answers CONNECT.
MQTT_READY_URL="ws://$ws/mqtt" timeout 45 node --input-type=module <<'JS'
import { setTimeout as delay } from 'node:timers/promises';
import { createTcpClient } from 'mqtt';
import { createWebSocketClient } from 'mqtt/ws';

const host = '127.0.0.1';
const port = Number(process.env.MQTT_TEST_PORT);
const options = { clientId: 'packed-ready', timeoutMs: 1000 };
for (const create of [
  () => createTcpClient({ ...options, host, port }),
  () => createWebSocketClient({ ...options, url: process.env.MQTT_READY_URL }),
]) {
  const deadline = Date.now() + 30000;
  for (;;) {
    try {
      await (await create().connect()).disconnect();
      break;
    } catch (error) {
      if (Date.now() >= deadline) throw error;
      await delay(250);
    }
  }
}
JS
trap - ERR

check() {
  echo "Running $1 over $transport."
  timeout 20 node "$1"
}

transport=TCP
unset MQTT_TEST_WS_URL
check publish-properties.mjs
MQTT_TEST_ITERATIONS=6 MQTT_OUTBOUND_TOPIC_ALIAS_MAXIMUM=3 MQTT_INBOUND_TOPIC_ALIAS_MAXIMUM=3 check wire-bytes.ts
for transport in TCP WebSocket; do
  if [[ $transport == WebSocket ]]; then export MQTT_TEST_WS_URL="ws://$ws/mqtt"; fi
  check broker.mjs
  check will.mjs
  check session-state.ts
done
