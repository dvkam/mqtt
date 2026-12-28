#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
npm ci --ignore-scripts --no-audit --no-fund

# The npm package named opifex is an unrelated project.
commit=025d247a9397e0dba0625a456db7b8aa50e80069
archive=node_modules/opifex.tar.gz
curl -fsSL "https://codeload.github.com/seriousme/opifex/tar.gz/$commit" -o "$archive"
echo "d49e958d60b69814e155b262dcd8eb66613ddd6d13a175a60e5dc2d42a4f8ba5  $archive" | sha256sum --check
tar -xzf "$archive" -C node_modules "opifex-$commit/mqttPacket"
ln -s "opifex-$commit/mqttPacket" node_modules/opifex
