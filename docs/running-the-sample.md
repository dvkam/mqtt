# Running the sample

Save this as `mosquitto-local.conf` and run `mosquitto -c mosquitto-local.conf` in a second terminal. The broker needs WebSocket support for the browser listener.

```conf
listener 1883 127.0.0.1
protocol mqtt
listener 18884 127.0.0.1
protocol websockets
allow_anonymous true
persistence false
```

If you have Docker on Linux and no local Mosquitto, save the same file in a new directory called `local-broker` in the checkout. Run this command from the checkout root and leave it running. The launcher mounts that directory read-only and uses the pinned broker image from CI.

```sh
MQTT_BROKER_DIR="$PWD/local-broker" bash test/packed/mosquitto-container.sh -c "$PWD/local-broker/mosquitto-local.conf"
```

Both listeners accept anonymous local connections. Use them for the sample. In a separate ESM project, install the preview tarball, copy `sample/sample.ts`, and run `node sample.ts` with a [supported Node version](../README.md). `MQTT_HOST` defaults to `127.0.0.1`. `MQTT_PORT` defaults to `1883`. From the checkout, `pnpm build` followed by `node sample/sample.ts` also works.

The example subscribes and publishes on `example/echo`. It checks the response within five seconds, sends a ping, and disconnects. After disconnect it prints `Received an echo on example/echo`.

For WebSocket use `ws://127.0.0.1:18884/mqtt` in the [Node](../README.md#node-websocket) or [browser](../README.md#browser-websocket) echo. The [playground](../playground/README.md#run-it) has its own broker configuration on port 18900. You can also enter the sample URL in its WebSocket URL field.

The [packed broker checks](packed-broker.md) run against Mosquitto and EMQX.
