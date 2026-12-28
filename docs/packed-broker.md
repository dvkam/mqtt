# Packed broker checks

Required CI runs the installed tarball against the official Eclipse Mosquitto 2.0.22 container. The consumer installs `ws` next to the tarball, because the WS and WSS sessions use `mqtt/ws` and `ws` is an optional peer. The launcher pins the multi-platform manifest to `sha256:81a6193ae693942a3231cd3ac52875b02b7e3a19da671b2fb4b55cc874c5b279`, checked from the official image metadata on 11 November 2026. [Official image](https://hub.docker.com/_/eclipse-mosquitto)

The workflow pulls the image with a 180-second deadline before starting the ten-second broker readiness check. TCP and WS/WSS use the same image and existing configurations. The container shares the Linux runner's network, runs with the runner's UID and GID, and mounts the broker configuration and generated certificates read-only at their existing absolute paths. The launcher replaces its shell with the Docker process so the existing broker PID trap can send termination to it. Docker forwards that signal to Mosquitto and removes the stopped container.

The required checks cover the public MQTT 5 clients, unknown CA, hostname mismatch, client certificates and the proxy paths. They use the existing consumer deadlines and preserve their exit status. Scheduled browser tools still use the runner's package setup.

## A second MQTT 5 broker

The optional `packed-emqx` job downloads the tarball that `packed-consumer` tested. It installs the tarball and `ws` in a fresh directory. [The launcher](../test/packed/emqx-container.sh) starts one EMQX 6.1.1 container on two ephemeral loopback ports. It waits for a successful MQTT connection on each port and removes the container even when a check fails.

On TCP and WebSocket the clients exchange messages at QoS 0, 1 and 2. They check handlers for overlapping filters, Will delivery and the packet size limit. A subscriber disconnects and a publisher sends a QoS 2 message while the subscriber is away. The subscriber resumes with the same `createSessionState()` object. Its handler gets the queued message without another SUBSCRIBE. After the subscriber unsubscribes, the publisher sends a retained message. A new subscription gets that message with RETAIN set.

### Differences between the brokers

EMQX sent one message for each overlapping filter. It acknowledged the unsubscribe before it delivered a buffered message for that filter. Mosquitto delivered the message first. [MQTT 5 section 3.10.4](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html#_Toc3901186) allows a broker to send buffered messages after an unsubscribe. The shared check waits for the handlers before it unsubscribes.

On TCP, [the wire check](../test/bench/wire-bytes.ts) sends six publications per workload. For the mixed workload the client advertises a Topic Alias Maximum of three. EMQX binds the three topics and sends the next three messages with empty topic names and the corresponding aliases. Mosquitto sends all six full topic names. Both brokers accept the client's aliases. [MQTT 5 section 3.3.2.3.4](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html#_Toc3901113) lets each sender decide whether to use aliases.

### EMQX 6.1.1 limitations

Two extra checks found broker behavior that the passing cases above avoid.

- On WebSocket, a subscriber disconnected with an active QoS 2 subscription. Another client published a retained message while the subscriber was away. On resume, EMQX sent the queued PUBLISH with header byte `0x35` in six runs. The original SUBSCRIBE had options byte `0x02`, so [MQTT-3.3.1-12](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html#_Toc3901104) requires RETAIN clear for this delivery. Mosquitto cleared it. The CI check uses separate messages for the offline queue and the new subscription.
- [The Mosquitto fault check](../test/packed/qos2.mjs) drops a PUBREC. On resume the client resends the PUBLISH with DUP and the same Packet Identifier as [MQTT-4.4.0-1](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html#_Toc3901238) requires. Mosquitto acknowledges it and the exchange completes. [EMQX keeps the identifier](https://github.com/emqx/emqx/blob/6.1.1/apps/emqx/src/emqx_session_mem.erl#L372-L386) and replies with PUBREC `0x91`, Packet Identifier in use. The client must stop the exchange. A separate TCP probe then sent a new PUBLISH with DUP clear and that identifier. EMQX returned `0x91` again, although [MQTT-4.3.3-9](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html#_Toc3901237) requires the broker to treat it as a new message after the refusal.

### Image choice

We chose [EMQX 6.1.1](https://hub.docker.com/v2/repositories/emqx/emqx/tags/6.1.1) for the smaller download and the inbound Topic Alias check. Its compressed Linux amd64 image was 147 MB. [HiveMQ CE 2026.6](https://hub.docker.com/v2/repositories/hivemq/hivemq-ce/tags/2026.6) was 204 MB. With the images cached, the median time from `docker run` to a successful MQTT 5 CONNACK was 8.6 seconds for EMQX and 4.6 seconds for HiveMQ CE. Each ran three times with two CPUs and 1,500 MiB of memory. Both starts fit the five-minute budget.

[The EMQX 6.1.1 license](https://github.com/emqx/emqx/blob/6.1.1/LICENSE#L33-L37) permits non-production use. [EMQX lists testing](https://www.emqx.com/en/content/license-faq) as one such use. [HiveMQ CE uses Apache 2.0](https://github.com/hivemq/hivemq-community-edition).

## Local reproduction

The existing local checks can use native Mosquitto. For a Linux host with Docker, set the broker directory before invoking the container launcher.

```sh
bash test/packed/mosquitto-container.sh --pull
MQTT_BROKER_DIR="$broker_dir" bash test/packed/mosquitto-container.sh -c "$broker_dir/broker.conf"
```

The Linux launcher tests check the digest, network mode, user, read-only mount, argument forwarding and nonzero exit propagation with a scripted Docker command. They run before the hosted job exercises a real container. Windows skips these Linux shell checks. Existing library tests continue to run on Windows.

For EMQX, start with a clean consumer directory that contains the installed tarball and the version of `ws` in `devDependencies`. Run these commands from the checkout.

```sh
cp test/packed/{broker.mjs,will.mjs,will-scenario.mjs,publish-properties.mjs,session-state.ts} test/bench/wire-bytes.ts "$consumer/"
bash test/packed/emqx-container.sh "$consumer"
```
