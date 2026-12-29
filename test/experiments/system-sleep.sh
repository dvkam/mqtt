#!/bin/bash
# Run from the repository root. All host programs run as the calling user.
set -euo pipefail
test -c /dev/kvm
root=$(mktemp -d /var/tmp/mqtt-sleep.XXXXXXXX)
src=$PWD/test/experiments
image=debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
broker=$(bash test/packed/mosquitto-container.sh --image)
pulled=()
function remove_guest() {
  if [[ -n ${proxy:-} ]]; then kill "$proxy" 2>/dev/null || true; wait "$proxy" || true; fi
  if [[ -n ${container:-} ]]; then docker rm -f "$container" >/dev/null || true; fi
  if [[ -n ${vm:-} ]]; then docker rm -f "$vm" >/dev/null || true; fi
  for ref in "${pulled[@]}"; do docker image rm "$ref" >/dev/null || true; done
  rm -rf "$root"
}
trap remove_guest EXIT
for ref in "$image" "$broker"; do
  if ! docker image inspect "$ref" >/dev/null 2>&1; then
    docker pull "$ref"
    pulled+=("$ref")
  fi
done

pnpm build
pnpm pack --pack-destination "$root" >"$root/pack.log"
mkdir "$root/lab"
cd "$root/lab"
export npm_config_cache=$root/npm-cache electron_config_cache=$root/electron-cache
cp "$(command -v node)" node
printf '{"private":true,"type":"module"}\n' > package.json
npm install --ignore-scripts --no-audit --no-fund ../durable-mqtt-*.tgz mqtt@5.18.1 ws@8.23.4 esbuild@0.27.3 electron@45.8.2
node node_modules/electron/install.js
node "$src/sleep-fixture.ts"
node_modules/.bin/esbuild --tsconfig-raw='{}' "$src/sleep-clients.ts" --format=esm --outfile=sleep-clients.mjs
node_modules/.bin/esbuild renderer.mjs --bundle --platform=browser --outfile=bundle.js
cp "$src/sleep-proxy.ts" "$src/sleep-guest.py" .
case ${1:-short} in
  short) echo 'short long pending outage' > phases;;
  defaults) echo defaults > phases;;
  *) exit 2;;
esac

port=$(node -e "require('net').createServer().listen(0,'127.0.0.1',function(){ console.log(this.address().port); this.close(); })")
printf 'listener %s 127.0.0.1\nallow_anonymous true\npersistence false\n' "$port" > broker.conf
container=$(docker run -d --memory=96m --network host --user "$(id -u):$(id -g)" -v "$PWD/broker.conf:/lab.conf:ro" "$broker" mosquitto -c /lab.conf)
node sleep-proxy.ts "$port" >../proxy.log &
proxy=$!
for _ in {1..100}; do if [[ -s routes.json ]]; then break; fi; sleep .1; done
test -s routes.json
cd ..
vm=$(docker run -d --cpus=2 --memory=2700m --network host --device /dev/kvm -v "$root:/work" "$image" sleep 1h)

# Only this temporary container installs packages. The guest uses a snapshot of a separate disk.
docker exec -i "$vm" bash -es <<'BUILD'
test -f /.dockerenv
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y --no-install-recommends qemu-system-x86 dbus-bin busybox iproute2 systemd-sysv libpam-systemd dbus linux-image-amd64 initramfs-tools kmod e2fsprogs python3 xvfb libatomic1 libgtk-3-0 libnss3 libasound2 libgbm1 fonts-dejavu-core libxss1 libxtst6
cd /work
root=/guest
mkdir -p $root/{boot,dev,home,lab,mnt,proc,root,run,sys,tmp,var/lib,var/log,var/tmp}
chmod 1777 $root/tmp $root/var/tmp
cp -a /{bin,sbin,lib,lib64,etc,usr} "$root/"
cp -a /var/lib/{dbus,systemd} "$root/var/lib/"
: > "$root/etc/machine-id"
cat > "$root/etc/systemd/system/mqtt-lab.service" <<'UNIT'
[Unit]
Requires=systemd-logind.service
After=systemd-logind.service systemd-udev-trigger.service
ConditionVirtualization=kvm
ConditionKernelCommandLine=mqtt_lab
[Service]
Type=oneshot
StandardOutput=tty
StandardError=tty
TTYPath=/dev/ttyS0
ExecStart=/bin/bash -ec 'mount -o ro /dev/vdb /lab && python3 -u /lab/sleep-guest.py'
TimeoutStartSec=300
UNIT
cp -L /vmlinuz kernel
cp -L /initrd.img initrd
chmod 644 kernel initrd
truncate -s 3G guest.img
mke2fs -q -F -t ext4 -d "$root" guest.img
truncate -s 850M lab.img
mke2fs -q -F -t ext4 -d lab lab.img
BUILD
cp "$src/sleep-vm.py" .
group=$(docker exec "$vm" stat -c %g /dev/kvm)
docker exec -u "$(id -u):$group" -w /work -e TMPDIR=/work "$vm" timeout -k 3 285 python3 -u sleep-vm.py ||
  { tail -40 serial.log; exit 1; }
python3 "$src/sleep-report.py" || { cat events.log proxy.log; exit 1; }
