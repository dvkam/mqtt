# MQTT connections after system sleep

This check measured how soon Node and Electron detected a lost MQTT connection and reconnected after a Linux guest woke from system sleep.

Keep the connection in [Electron's main process](recipes/electron.md#wake-after-sleep) when possible. A short sleep left its TCP connection usable in all five runs. A visible renderer lost its WebSocket in all five, without a page lifecycle event. If the renderer owns the connection, pass it the main process wake notification. A wake check also helps when TCP looks open but the broker no longer answers.

## What was measured

Node 26.13.0 and Electron 45.8.2 shared one Debian 12 guest in each run. Node used TCP with session state in memory. Electron main ran separate TCP clients with a session file and an outbox. A visible window on Xvfb used `durable-mqtt/browser` over WebSocket. The broker was Mosquitto 2.0.22 outside the guest. The broker's clock kept running. The tests used the packed client at `579bf53`, MQTT 5, `resume: true` and 300 seconds of session expiry. MQTT.js 5.18.1 used `protocolVersion: 5`, its own Client Identifier and its usual clean session.

- Five boots each covered a 3-second sleep and three 12-second sleeps. Both clients used Keep Alive 6 seconds and a 3-second connection timeout. The operation timeout was 2 seconds. With `random: () => 0`, the first retry waited 500 ms, except for the test of sleep during a retry delay. MQTT.js used `keepalive: 6`, `connectTimeout: 3000` and `reconnectPeriod: 500`.
- Three more boots each covered a 98-second sleep with the default timers of both clients. Keep Alive was 60 seconds and the connection timeout was 30 seconds. The operation timeout was 3 seconds. The first retry waited 500 to 1000 ms. MQTT.js used its default 1000 ms reconnect period.

The tables give milliseconds as the median and the range. Time starts at the guest kernel's ACPI resume, before user code ran. Notice means the first `retrying` event, or `close` in MQTT.js. Connected means the next `connected` event, or `connect` in MQTT.js. The renderer reported the loss before sleep, so its notice column starts at Electron's `suspend` event. All figures include scheduling delays. They describe this guest, relay and broker.

The wake check runs the [guide's function](recipes/electron.md#wake-after-sleep) on [powerMonitor resume](https://www.electronjs.org/docs/latest/api/power-monitor#event-resume) in Electron, on a forwarded notification in its renderer and on [PrepareForSleep(false)](https://www.freedesktop.org/software/systemd/man/latest/org.freedesktop.login1.html) in Node. It starts a pending retry or pings an open session. Socket errors still reach the client in every test.

Compare the **Timer only** rows with **MQTT.js**. Neither client received a wake call in those rows. The **Wake check** rows show the effect of adding that call to `durable-mqtt`. An MQTT.js application can also act on wake. MQTT.js 5.18.1 exposes [`sendPing()`](https://github.com/mqttjs/MQTT.js/blob/v5.18.1/src/lib/client.ts#L3056-L3059) to send PINGREQ and [`reconnect()`](https://github.com/mqttjs/MQTT.js/blob/v5.18.1/src/lib/client.ts#L2288-L2317) to reconnect. The test did not call either method on wake.

## When the broker closes TCP

In the long sleeps the broker closed idle TCP connections after missing Keep Alive. The relay passed the close to the client. A write on wake can expose the closed socket before TCP delivers the close on its own.

| Process | Client | Short settings, notice | Connected | Defaults, notice | Connected |
| --- | --- | ---: | ---: | ---: | ---: |
| Node | Wake check | 46 (37 to 90) | 560 (552 to 594) | 44 (41 to 52) | 802 (754 to 946) |
| Node | Timer only | 893 (522 to 1625) | 1403 (1030 to 2130) | 2471 (2013 to 3047) | 3305 (2560 to 3795) |
| Node | MQTT.js | 901 (530 to 1631) | 1421 (1041 to 2143) | 2485 (2020 to 3056) | 3501 (3031 to 4070) |
| Electron, session file | Wake check | 48 (41 to 117) | 563 (551 to 622) | 43 (43 to 46) | 653 (589 to 987) |
| Electron, session file | Timer only | 1622 (1312 to 1908) | 2126 (1828 to 2414) | 3043 (2472 to 3058) | 3713 (3134 to 4033) |
| Electron main | MQTT.js | 1319 (772 to 1627) | 1840 (1282 to 2135) | 3049 (2482 to 3061) | 4058 (3491 to 4073) |
| Electron, outbox | Wake check | 49 (40 to 123) | 571 (548 to 630) | 43 (43 to 45) | 724 (645 to 779) |
| Electron, outbox | Timer only | 1621 (1311 to 1907) | 2132 (1819 to 2411) | 3042 (2471 to 3057) | 3649 (3235 to 3991) |

## When TCP stays open but stops answering

For a separate connection the relay hid the close and discarded further writes until the client opened a new connection. The [Keep Alive and operation deadlines](deadlines.md#keep-alive) count time on the running clock. An idle client can take up to three quarters of Keep Alive to send PINGREQ, then wait for the operation timeout. That gives about 6.5 seconds with the short settings and 48 seconds with defaults, less time already spent awake. The retry delay and a new connection come after that.

| Process | Client | Short settings, notice | Connected | Defaults, notice | Connected |
| --- | --- | ---: | ---: | ---: | ---: |
| Node | Wake check | 2052 (2033 to 2080) | 2562 (2547 to 2589) | 3043 (3040 to 3045) | 3837 (3619 to 3926) |
| Node | Timer only | 5534 (5480 to 5660) | 6040 (5988 to 6163) | 46960 (46954 to 47059) | 47672 (47641 to 47897) |
| Node | MQTT.js | 8049 (7992 to 8162) | 8552 (8500 to 8669) | 88965 (88947 to 89079) | 89974 (89954 to 90085) |
| Electron, session file | Wake check | 2047 (2037 to 2102) | 2554 (2547 to 2611) | 3042 (3041 to 3054) | 3897 (3689 to 3946) |
| Electron, session file | Timer only | 6024 (6001 to 6070) | 6526 (6504 to 6580) | 47458 (47434 to 47483) | 48230 (48224 to 48309) |
| Electron main | MQTT.js | 8285 (8245 to 8318) | 8793 (8752 to 8826) | 89275 (89245 to 89306) | 90283 (90248 to 90315) |
| Electron, outbox | Wake check | 2060 (2038 to 2101) | 2569 (2550 to 2609) | 3044 (3043 to 3051) | 3875 (3768 to 3981) |
| Electron, outbox | Timer only | 6043 (5994 to 6084) | 6548 (6497 to 6591) | 47469 (47457 to 47532) | 48190 (48171 to 48266) |

With the wake check the time from PINGREQ to `retrying` on silent TCP was 2005 ms (2000 to 2016) with the short settings and 3006 (3004 to 3013) ms with defaults. The operation deadline applied from the ping. A wake notification alone says nothing about network availability.

## When Electron closes the WebSocket

The renderer stayed visible. There was no `visibilitychange`, `freeze` or DOM `resume`, and [watchPageLifecycle](page-lifecycle.md#system-sleep) reported no return. The reconnecting client reported `retrying` with `ERR_MQTT_TRANSPORT` during suspend, then called `onSessionEnd`. The timer continued with the remaining delay after wake. Forwarding the main process notification skipped that delay. During the 3-second sleep even the short connection test needed a new WebSocket. It connected 51 ms (47 to 54) after wake with the notification.

| Renderer | Short settings, retry or close after suspend | Connected after wake | Defaults, retry or close after suspend | Connected after wake |
| --- | ---: | ---: | ---: | ---: |
| Wake check | 17 (3 to 22) | 60 (53 to 136) | 19 (19 to 26) | 57 (53 to 60) |
| Timer only | 19 (4 to 27) | 441 (414 to 454) | 20 (19 to 20) | 632 (546 to 766) |
| MQTT.js | 23 (7 to 33) | 443 (423 to 458) | 25 (23 to 31) | 911 (891 to 912) |

## Work in progress

Each row used a 12-second sleep and the wake check. The table gives the time from wake to connection.

| State at sleep | Node | Electron, session file | Electron, outbox | Renderer |
| --- | ---: | ---: | ---: | ---: |
| Waiting for PUBACK | 595 (572 to 619) | 564 (560 to 593) | 587 (559 to 591) | 66 (59 to 73) |
| Running a handler | 607 (568 to 625) | 572 (555 to 591) | 584 (567 to 592) | 69 (60 to 81) |
| Link down for 4 s after wake | 5863 (5828 to 5905) | 6151 (6108 to 6172) | 6167 (6120 to 6192) | 4059 (4054 to 4160) |
| In the retry delay | 57 (39 to 74) | 59 (43 to 68) | 60 (43 to 68) | 68 (62 to 81) |
| Waiting for CONNACK | 2517 (2417 to 2566) | 2939 (2905 to 3080) | 3049 (3002 to 3102) | 74 (61 to 81) |

- The relay withheld PUBACK after the broker accepted a QoS 1 publication. The original publish promise rejected. The resumed client reported the resend in `connected`, then reported `puback`. An outside subscriber saw each such publication twice. A [QoS 1 retry](reconnect.md) can repeat a side effect.
- A handler started before sleep and finished 100 ms after the application observed wake. The broker sent the publication again with DUP set. The client acknowledged only the second delivery. In the renderer that second call started before the first finished in all five runs. Use an application identifier and record it with the side effect, even when handlers run one at a time on each connection.
- QEMU kept the guest link down for four seconds after wake. The outbox committed a second entry 48 ms (39 to 128) after wake while the first still lacked PUBACK. Both entries and one made after recovery got `accepted` results. The outside subscriber saw the first twice and the others once. Only the outbox test required local acceptance while offline.
- One relay closed the first connection to start a 3-second retry delay. The wake check started that retry. Another relay held back CONNACK. The wake check left the attempt alone. The TCP attempt expired after 2981 to 2998 ms of awake time from CONNECT. The renderer lost the open attempt during suspend.

Every client sent a final QoS 1 message after recovery. The subscriber saw each once. No test lost a message or showed a burst of overdue retries. Electron emitted two resume events per sleep. The guard in the guide kept a second check from starting while the first was running.

## Repeat the check

Run `bash test/experiments/system-sleep.sh` from the repository root for one boot with the short settings. Append `defaults` for one boot with the default timers. This manual test needs Linux x86-64, Docker with access to KVM, Python 3, the repository toolchain and several GB free under `/var/tmp`. It downloads the guest packages, Electron and the comparison client. It runs outside CI.

The disposable guest has two virtual CPUs, 1536 MiB of memory and a Linux 6.1 kernel. Only the guest asks logind to suspend. [QEMU](https://www.qemu.org/docs/master/interop/qemu-qmp-ref.html) waits for the suspended state before timing S3 and waking the guest. Across the short series [CLOCK_MONOTONIC](https://man7.org/linux/man-pages/man3/clock_gettime.3.html) advanced only 100 to 237 ms between samples around sleep. CLOCK_BOOTTIME advanced by another 2690 to 3830 ms for the 3-second sleeps and 12036 to 12106 ms for the 12-second sleeps. For the 98-second sleeps the running clock advanced 206 to 248 ms and the extra time was 98067 to 98856 ms. The test checks both clocks on every cycle.

The guest runs only local fixtures and starts Electron with `--no-sandbox` as root. Keep the sandbox in applications. Other kernels, power modes, browsers and network paths can give different events and times.
