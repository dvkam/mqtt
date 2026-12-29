#!/usr/bin/env bash
set -Eeuo pipefail
image=emqx/emqx@sha256:321816097adec308ef3836bca578f0b909e134ca8bb0fffe72c32920c8f2b39c
if [[ ${1:-} == --image ]]; then
  echo "$image"
  exit 0
fi
here=$(cd "$(dirname "$0")" && pwd)
if [[ ${1:-} == --restart ]]; then
  broker=${2:?Pass the running EMQX container ID}
  docker restart --timeout 5 "$broker" >/dev/null
else
  cd "${1:?Pass the installed consumer directory}"
  echo "Starting EMQX 6.1.1 from $image."
  broker=$(docker run -d --memory 1500m --cpus=2 -e EMQX_MQTT__MAX_CLIENTID_LEN=64 -p 127.0.0.1::1883 -p 127.0.0.1::8083 -p 127.0.0.1::18083 "$image")
  trap 'docker rm -f "$broker" >/dev/null' EXIT
  trap 'exit 1' INT TERM
fi
report_failure() {
  echo 'An EMQX check failed. The broker logged the following lines.' >&2
  docker logs --tail 60 "$broker" 2>&1 | grep -Eiv 'cookie|password|token|secret|credential' >&2 || true
}
trap report_failure ERR
# The listeners start before the license checker. Ignore the first startup banner after a restart.
started=$(docker inspect -f '{{.State.StartedAt}}' "$broker")
timeout 35 bash -s -- "$broker" "$started" <<'BASH'
until docker logs --since "$2" "$1" 2>&1 | grep -Fq "EMQX Enterprise 6.1.1 is running now!"; do sleep 0.5; done
BASH
if [[ ${1:-} == --restart ]]; then
  docker port "$broker" 1883/tcp
  exit 0
fi
tcp=$(docker port "$broker" 1883/tcp)
ws=$(docker port "$broker" 8083/tcp)
export MQTT_TEST_PORT="${tcp##*:}"
MQTT_READY_URL="ws://$ws/mqtt" timeout 10 node --input-type=module <<'JS'
import assert from 'node:assert/strict';
import { createTcpClient } from 'durable-mqtt';
import { createWebSocketClient } from 'durable-mqtt/ws';

const tcp = { host: '127.0.0.1', port: Number(process.env.MQTT_TEST_PORT) };
const ws = { url: process.env.MQTT_READY_URL };
for (const [factory, options] of [[createTcpClient, tcp], [createWebSocketClient, ws]]) {
  await assert.rejects(factory({ ...options, clientId: 'a'.repeat(65) }).connect(), {
    code: 'ERR_MQTT_REFUSED', reasonCode: 0x85, fatal: true,
  });
  const session = await factory({ ...options, clientId: 'a'.repeat(64) }).connect();
  await session.disconnect();
}
console.log('EMQX refused 65-byte Client Identifiers and accepted 64 bytes on TCP and WebSocket.');
JS

if [[ ${MQTT_TEST_CHROMIUM:-} == 1 ]]; then
  MQTT_TEST_WILL=1 timeout 30 node "$here/websocket-session-check.ts" "$PWD" "ws://$ws/mqtt" chromium
  exit 0
fi

check() {
  echo "Running $1 over $transport."
  timeout 20 node "$1"
}

transport=TCP
unset MQTT_TEST_WS_URL
cp "$here/outbox-gateway.ts" ./outbox-gateway.ts
timeout 40 node outbox-gateway.ts
check publish-properties.mjs
MQTT_TEST_ITERATIONS=6 MQTT_OUTBOUND_TOPIC_ALIAS_MAXIMUM=3 MQTT_INBOUND_TOPIC_ALIAS_MAXIMUM=3 check wire-bytes.ts
for transport in TCP WebSocket; do
  if [[ $transport == WebSocket ]]; then export MQTT_TEST_WS_URL="ws://$ws/mqtt"; fi
  check broker.mjs
  check will.mjs
  check session-state.ts
done
echo 'Running scram.mjs over TCP and WebSocket.'
EMQX_API_URL="http://$(docker port "$broker" 18083/tcp)/api/v5" timeout 40 node scram.mjs
timeout 60 node emqx-restart.ts "$here/emqx-container.sh" "$broker"
