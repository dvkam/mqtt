"""Count main-thread user instructions in the packed publish and TCP echo loops."""

import itertools
import os
from pathlib import Path
import random
import shutil
from statistics import median
import subprocess
import sys
import tempfile


def instrument(source, command, reply, echo):
    # Only the temporary runners need to know about perf's control pipes.
    start = "const start = performance.now();"
    stop = "const elapsed = performance.now() - start;"
    code = source.read_text()
    if code.count(start) != 1 or code.count(stop) != 1:
        sys.exit(f"Check the timing boundaries in {source}")
    gate = f"""
import {{ readSync, writeSync }} from 'node:fs';
function count(command) {{
  writeSync({command}, command + '\\n');
  const reply = Buffer.alloc(32);
  const bytes = readSync({reply}, reply, 0, reply.length, null);
  if (!reply.toString('utf8', 0, bytes).startsWith('ack\\n')) throw Error('Missing perf acknowledgment');
}}
"""
    # Let the final inbound acknowledgment leave before changing the counter.
    drain = "await new Promise(resolve => setImmediate(resolve));" if echo else ""
    warmup = "for (let i = 0; i < 10000; i++) await echo(String(i));" if echo else ""
    code = code.replace(start, f"{warmup}\n{drain}\ncount('enable');\n{start}")
    return gate + code.replace(stop, f"{stop}\n{drain}\ncount('disable');")


def measure(runner, pipes, env):
    control, _, _, ack = pipes
    result = subprocess.run(
        ["timeout", "60", "perf", "stat", "--no-inherit", "-D", "-1",
         f"--control=fd:{control},{ack}", "-e", "instructions:u", "-x", ";",
         "--no-big-num", "--", "node", "--random-seed=263014", runner],
        pass_fds=pipes, capture_output=True, text=True, env=env,
    )
    for line in result.stderr.splitlines():
        fields = line.split(";")
        if len(fields) >= 3 and fields[2] == "instructions:u" and fields[0].isdigit():
            if result.returncode == 0 and int(fields[0]) > 0:
                return int(fields[0]) / int(env["MQTT_TEST_ITERATIONS"])
    sys.exit(f"Cannot count instructions for {runner} (exit {result.returncode}).\n{result.stderr}")


def summary(values, fmt):
    return f"{median(values):{fmt}} ({min(values):{fmt}} to {max(values):{fmt}})"


def compare(root, source, iterations, echo):
    env = {k: v for k, v in os.environ.items() if not k.startswith("MQTT_")}
    env.update(MQTT_TEST_PORT=port, MQTT_TEST_QOS=qos, MQTT_TEST_ITERATIONS=iterations)
    pipes = (*os.pipe(), *os.pipe())
    try:
        code = instrument(source, pipes[1], pipes[2], echo)
        runs = {name: [] for name in builds}
        for name in builds:
            (root / name / source.name).write_text(code)
        orders = list(itertools.permutations(builds))
        random.Random(263014).shuffle(orders)
        print(f"{source.name}, QoS {qos}, {iterations} operations per run", flush=True)
        for order in orders:
            for name in order:
                runs[name].append(measure(root / name / source.name, pipes, env))
            print("  ".join(f"{name} {runs[name][-1]:.1f}" for name in order), flush=True)
    finally:
        for fd in pipes:
            os.close(fd)
    for name, counts in runs.items():
        print(f"{name} instructions per operation: {summary(counts, ',.1f')}")
    for name, ref in [("copy", "base"), ("candidate", "base"), ("candidate", "copy")]:
        changes = [a / b - 1 for a, b in zip(runs[name], runs[ref])]
        print(f"{name} vs {ref}: {summary(changes, '+.2%')}")


if len(sys.argv) != 3:
    sys.exit("Usage: MQTT_TEST_PORT=<port> python3 packed-instructions.py <baseline> <candidate>")
paranoid = Path("/proc/sys/kernel/perf_event_paranoid")
if sys.platform != "linux" or not paranoid.is_file() or int(paranoid.read_text()) > 1:
    sys.exit("This benchmark requires Linux with kernel.perf_event_paranoid at most 1.")
for tool in ("perf", "timeout", "node"):
    if not shutil.which(tool):
        sys.exit(f"This benchmark requires {tool} on PATH.")
iterations = os.getenv("MQTT_TEST_ITERATIONS")
if iterations is not None and (not iterations.isdecimal() or int(iterations) <= 0):
    sys.exit("MQTT_TEST_ITERATIONS must be a positive integer.")
port = os.getenv("MQTT_TEST_PORT", "")
qos = os.getenv("MQTT_TEST_QOS", "0")
if not port.isdecimal() or not 1 <= int(port) <= 65535 or qos not in ("0", "1"):
    sys.exit("Set MQTT_TEST_PORT to the loopback Mosquitto port and MQTT_TEST_QOS to 0 or 1.")
base, candidate = [Path(arg).resolve() / "node_modules" for arg in sys.argv[1:]]
builds = {"base": base, "copy": base, "candidate": candidate}
packages = [(path / "durable-mqtt").resolve() for path in (base, candidate)]
if packages[0] == packages[1] or not all((p / "package.json").is_file() for p in packages):
    sys.exit("Install durable-mqtt independently in both consumer directories.")

bench = Path(__file__).resolve().parent
with tempfile.TemporaryDirectory() as work:
    root = Path(work)
    for name, modules in builds.items():
        shutil.copytree(modules, root / name / "node_modules", symlinks=True)
    (root / "experiments").mkdir()
    shutil.copy(bench.parent / "experiments/latencies.ts", root / "experiments")
    publish = "packed-qos0.ts" if qos == "0" else "packed-qos1-qos2.ts"
    compare(root, bench / publish, iterations or "200000", False)
    compare(root, bench.parent / "packed/broker.mjs", iterations or "20000", True)
