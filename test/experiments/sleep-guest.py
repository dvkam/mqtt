"""Runs as a service inside a disposable KVM guest with its own kernel and logind."""
from pathlib import Path
import json
import os
import subprocess as sp
import sys
import time
import traceback


def command(*args):
    return sp.check_output(args, text=True).strip()

if not ('mqtt_lab' in Path('/proc/cmdline').read_text().split()
        and command('systemd-detect-virt', '--vm') == 'kvm'
        and Path('/sys/class/dmi/id/product_name').read_text().strip() == 'MQTT-Sleep-Lab'):
    sys.exit('Only the MQTT lab guest may run this workload')


def clock():
    return [time.monotonic(), time.clock_gettime(time.CLOCK_BOOTTIME), time.time()]


def sleep_guest():
    before = clock()
    print('suspending', before)
    command('busctl', 'call', 'org.freedesktop.login1', '/org/freedesktop/login1',
            'org.freedesktop.login1.Manager', 'Suspend', 'b', 'false')
    for _ in range(1200):
        now = clock()
        if now[1] - before[1] - (now[0] - before[0]) > 1:
            break
        time.sleep(.005)
    elapsed = [round((b - a) * 1000, 1) for a, b in zip(before, now)]
    print('elapsed (ms), monotonic, boottime, realtime', elapsed)
    assert elapsed[1] - elapsed[0] > 1000, 'No suspended time on guest clocks'
    # printk can count time that CLOCK_MONOTONIC excludes. Sample its own clock again after resume.
    with open('/dev/kmsg', 'w') as stream:
        mark = time.time()
        print('<6>lab-time-sample', file=stream, flush=True)
    log = command('dmesg', '--color=never').splitlines()
    def stamp(pattern):
        line = next(s for s in reversed(log) if pattern in s)
        print(line)
        return float(line.split(']')[0].lstrip('[ '))
    wake = mark - stamp('lab-time-sample') + stamp('Low-level resume complete')
    print('wake timestamp', wake, 'until Python ran', round((now[2] - wake) * 1000), 'ms')
    return [*elapsed, round(wake * 1000)]


def run(phase):
    print('PHASE', phase)
    env = dict(os.environ, PHASE=phase, HOME='/root', DISPLAY=':99')
    electron = '/lab/node_modules/electron/dist/electron'
    with open('/run/messages', 'w') as err:
        procs = [
            sp.Popen(['/lab/node', '/lab/native.mjs'], env=env, stdout=err, stderr=err),
            sp.Popen([electron, '--no-sandbox', '--disable-gpu', '--ozone-platform=x11',
                      '--user-data-dir=/tmp/profile-' + phase, '/lab/native.mjs'], env=env, stdout=err, stderr=err)
        ]
        for _ in range(600):
            if any(p.poll() is not None for p in procs):
                raise RuntimeError('Client exited during startup')
            if all(p.exists() and p.read_text() == phase for p in map(Path, ['/run/node', '/run/file', '/run/box', '/run/page'])):
                break
            time.sleep(.025)
        else:
            raise RuntimeError('Clients did not get ready')
        time.sleep(.25)
        elapsed = sleep_guest()
        with open('/run/events', 'a') as events:
            print(json.dumps([elapsed[-1], phase, 'clock', *elapsed[:3]]), file=events)
        for trial in range(120):
            if all(p.poll() is not None for p in procs):
                break
            time.sleep(1)
            if trial in [10, 55, 96]:
                print('client state', [(p.pid, p.poll()) for p in procs])
                print(Path('/run/events').read_text()[-500:])
        assert all(p.poll() == 0 for p in procs), 'Client failed'
        emit()
        print('DONE', phase)


def emit():
    path = Path('/run/events')
    if path.exists():
        for line in path.read_text().splitlines():
            print('ROW', line)
        path.write_text('')


try:
    print('KVM guest', command('uname', '-r'), Path('/sys/power/mem_sleep').read_text().strip())
    assert '[deep]' in Path('/sys/power/mem_sleep').read_text()
    command('ip', 'link', 'set', 'eth0', 'up')
    command('ip', 'addr', 'add', '10.0.2.15/24', 'dev', 'eth0')
    command('ip', 'route', 'add', 'default', 'via', '10.0.2.2')
    sp.Popen(['Xvfb', ':99', '-screen', '0', '1024x768x24', '-nolisten', 'tcp'])
    time.sleep(.5)
    for phase in Path('/lab/phases').read_text().split():
        run(phase)
    print('LAB COMPLETE')
except BaseException:
    traceback.print_exc()
    if Path('/run/messages').exists():
        print(Path('/run/messages').read_text(errors='replace')[-2500:])
    emit()
    print('LAB FAILED')
