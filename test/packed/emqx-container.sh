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
  echo 'EMQX did not finish startup or accept both MQTT connections. The broker logged the following lines.' >&2
  docker logs --tail 60 "$broker" 2>&1 | grep -Eiv 'cookie|password|token|secret|credential' >&2 || true
}
trap startup_failure ERR
tcp=$(docker port "$broker" 1883/tcp)
ws=$(docker port "$broker" 8083/tcp)
export MQTT_TEST_PORT="${tcp##*:}"

# A listener can accept CONNECT before the license checker starts. EMQX prints this after all applications start.
timeout 35 bash -s -- "$broker" <<'BASH'
until docker logs "$1" 2>&1 | grep -Fq "EMQX Enterprise 6.1.1 is running now!"; do sleep 0.5; done
BASH
MQTT_READY_URL="ws://$ws/mqtt" timeout 10 node --input-type=module <<'JS'
import { createTcpClient } from 'mqtt';
import { createWebSocketClient } from 'mqtt/ws';

const clientId = 'packed-ready';
const tcp = await createTcpClient({ clientId, host: '127.0.0.1', port: Number(process.env.MQTT_TEST_PORT) }).connect();
await tcp.disconnect();
const ws = await createWebSocketClient({ clientId, url: process.env.MQTT_READY_URL }).connect();
await ws.disconnect();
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
