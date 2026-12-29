#!/usr/bin/env bash
# Runs the packed programs in Bun and in Deno. Usage: runtimes.sh <consumer directory> <empty directory>, with
# MQTT_TEST_PORT set to the port of a broker that allows anonymous clients.
set -euo pipefail
consumer=$1
tools=$2
# The npm packages that hold the binaries. The bun and deno packages would fetch them from an install script.
npm install --prefix "$tools" --ignore-scripts --no-audit --no-fund @oven/bun-linux-x64@1.5.0 @deno/linux-x64-glibc@2.9.10
bun=$tools/node_modules/@oven/bun-linux-x64/bin/bun
deno=$tools/node_modules/@deno/linux-x64-glibc/deno
here=$(dirname "$0")
cp "$here"/{broker,custom-transport,first-connection-recovery,publish-properties,qos2,reconnect,request,session-file,session-resume,will,will-scenario}.mjs "$here/outbox-gateway.ts" "$consumer/"
cd "$consumer"
for program in {broker,custom-transport,first-connection-recovery,publish-properties,qos2,reconnect,request,session-file,session-resume,will}.mjs outbox-gateway.ts; do
  timeout 45 "$bun" "$program"
  # Deno prints an error of a worker and goes on, so the output has to be free of errors too.
  timeout 45 "$deno" run --allow-all --no-lock "$program" 2>&1 | tee deno.log
  if grep -q 'Uncaught' deno.log; then exit 1; fi
done
echo "Packed programs passed in Bun $("$bun" --version) and $("$deno" --version | head -1)"
