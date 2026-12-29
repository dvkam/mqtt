"""Run inside the QEMU container. The QMP commands only affect this guest."""
from pathlib import Path
import json
import socket
import subprocess as sp
import time

cycles = [(98, False)] if Path('lab/phases').read_text().strip() == 'defaults' else [(3, False), (12, False), (12, False), (12, True)]


def run():
    with socket.socket(socket.AF_UNIX) as s:
        for i in range(300):
            if qemu.poll() is not None:
                raise RuntimeError('QEMU stopped during boot')
            try:
                s.connect('qmp')
                break
            except (FileNotFoundError, ConnectionRefusedError):
                time.sleep(.02)
        f = s.makefile('rwb', buffering=0)
        assert 'QMP' in json.loads(f.readline())
        def send(cmd, **args):
            f.write(json.dumps(dict(execute=cmd, arguments=args)).encode() + b'\n')
            while line := f.readline():
                reply = json.loads(line)
                if 'event' in reply:
                    continue
                assert 'return' in reply, reply
                return reply['return']
            raise RuntimeError('QMP closed')
        send('qmp_capabilities')
        for duration, stall in cycles:
            start = time.monotonic()
            while send('query-status')['status'] != 'suspended':
                assert 'LAB FAILED' not in Path('serial.log').read_text(errors='replace')
                if time.monotonic() - start > 70:
                    raise RuntimeError('No guest S3 within 70 seconds')
                time.sleep(.05)
            print('S3 for', duration, 's', flush=True)
            time.sleep(duration)
            if stall:
                send('set_link', name='guestnic', up=False)
            send('system_wakeup')
            print('wake', time.time(), flush=True)
            if stall:
                # QEMU can raise the carrier again at resume.
                send('set_link', name='guestnic', up=False)
                time.sleep(4)
                send('set_link', name='guestnic', up=True)
                print('link up', time.time(), flush=True)
        for _ in range(1300):
            output = Path('serial.log').read_text(errors='replace')
            assert 'LAB FAILED' not in output
            if 'LAB COMPLETE' in output:
                send('quit')
                return
            time.sleep(.1)
        raise RuntimeError('No result from guest')

Path('qmp').unlink(missing_ok=True)
qemu = sp.Popen([
    'qemu-system-x86_64', '-machine', 'pc,accel=kvm', '-cpu', 'host', '-m', '1536', '-smp', '2',
    '-smbios', 'type=1,product=MQTT-Sleep-Lab',
    '-display', 'none', '-no-reboot', '-qmp', 'unix:qmp,server=on,wait=off',
    '-kernel', 'kernel', '-initrd', 'initrd', '-append',
    'root=/dev/vda rw console=ttyS0 quiet net.ifnames=0 mqtt_lab systemd.unit=mqtt-lab.service',
    '-drive', 'file=guest.img,format=raw,if=virtio,snapshot=on',
    '-drive', 'file=lab.img,format=raw,if=virtio,readonly=on',
    '-netdev', 'user,id=lan', '-device', 'virtio-net-pci,id=guestnic,netdev=lan',
    '-serial', 'file:serial.log',
])
try:
    run()
finally:
    if qemu.poll() is None:
        qemu.kill()
        qemu.wait()
    rows = (s[4:] for s in Path('serial.log').read_text(errors='replace').splitlines() if s.startswith('ROW '))
    Path('events.log').write_text('\n'.join(rows) + '\n')
