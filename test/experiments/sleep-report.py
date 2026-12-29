"""Check the delivery and event logs. Report milliseconds from the guest's ACPI resume."""
from pathlib import Path
import json


def read(name):
    return [json.loads(row) for row in Path(name).read_text().splitlines()]


events = read('events.log')
network = read('proxy.log')
phases = Path('lab/phases').read_text().split()
sleeps = {key: (t, *data) for t, key, kind, *data in events if kind == 'clock'}
assert list(sleeps) == phases
assert [e for _, key, e, *_ in events if key == 'page'] == ['visible'] * len(phases)
routes = json.loads(Path('lab/routes.json').read_text())
for phase, (wake, mono, boot, wall) in sleeps.items():
    expected = {'short': 3, 'defaults': 98}.get(phase, 12)
    print(phase, 'monotonic', mono, 'boottime', boot, 'wall', wall)
    assert abs(boot - mono - expected * 1000) < 1500
    assert mono < 1500
    suspend = max(t for t, key, e, *_ in events if key == 'powerMonitor' and e == 'suspend' and t < wake)
    for source in ['powerMonitor', 'logind']:
        assert any(key == source and e == 'wake' and abs(t - wake) < 1500 for t, key, e, *_ in events)
    for role in ['node', 'file', 'box', 'page']:
        for name in routes[phase + role]:
            client = role + '-' + name
            trace = [(t - wake, event, data) for t, key, event, *data in events if key == client]

            def times(event):
                return [t for t, what, data in trace if what == event]

            received = [row[3] for row in network if row[1:3] == ['lab/' + client, 'received']]
            connected = times('connected')
            retries = [t for t in times('close' if name.endswith('mqtt') else 'retrying') if t < connected[-1]]
            notice = retries[0] if retries else None
            if notice is not None and role == 'page' and notice < 0:
                notice = str(wake + notice - suspend) + ' after suspend'
            print(client, 'notice', notice, 'connected', connected[-1] if retries else 'survived', 'received', received)
            assert len(times('verified')) == 1 and received.count('after') == 1, trace
            if name in ['silent-watch', 'live'] and role != 'page':
                packets = [data[0] for _, e, data in trace if e in ['outbound', 'inbound'] and data[0].startswith('ping')]
                print(client, 'wake checks', packets)
                if name == 'silent-watch':
                    assert packets == ['pingreq'], trace
                else:
                    # A second notification can arrive after the first response.
                    count = packets.count('pingreq')
                    assert 1 <= count <= len(times('resume')) and packets == ['pingreq', 'pingresp'] * count, trace
            if phase == 'short' and not retries:
                assert len(connected) == 1
            else:
                assert retries and connected[-1] > 0
                assert len(connected) == (1 if name in ['retry', 'opening'] else 2)
                assert all(b - a >= 250 for a, b in zip(retries, retries[1:]))
            if name in ['publish', 'offline']:
                assert any(row[1:3] == [client, 'withheld PUBACK'] for row in network)
                assert 1 <= received.count('before') <= 2
                assert times('puback')[0] >= connected[-1]
                assert any(data[1] and data[2] for _, e, data in trace if e == 'connected')
                if name == 'publish':
                    assert [data[0] for _, e, data in trace if e == 'rejected'] == ['before']
            if name == 'handler':
                assert len(times('start')) == len(times('finish')) == 2
                assert [data[-1] for _, e, data in trace if e == 'start'] == [False, True]
                assert len([1 for _, e, data in trace if e == 'outbound' and data == ['puback']]) == 1
            if name == 'offline':
                assert received.count('offline') == 1 and connected[-1] > 3800
                if role == 'box':
                    assert 0 < times('committed')[1] < 3800
                    assert [data[1] for _, e, data in trace if e == 'result'] == ['accepted'] * 3
            assert not any(data[-1] for _, e, data in trace if e == 'connected' and len(data) == 4)
