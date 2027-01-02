# Supported platforms

The last column says what CI checks. Other versions may work, but nobody checks them.

| Part | Supported | Checked in CI |
| --- | --- | --- |
| Protocol | MQTT 5 | Both brokers below and scripted peers. MQTT 3.1.1 is not supported. |
| Node | 24.24.0 or later in the 24.x line, 26.13.0 or later in the 26.x line | The test suite on both minimums, on Ubuntu. Windows and the installed package run on 26.13.0. |
| [Electron](recipes/electron.md) | Not promised | [The Linux check](../test/packed/electron.ts) runs the main process and preload from an ASAR archive with Electron 45.8.2. |
| Bun | Not promised | Bun 1.5.0 runs [the packed programs](../test/packed/runtimes.sh) on Ubuntu for each pull request. |
| Deno | Not promised | Deno 2.9.10 runs the same programs. The Deno team [ends its development](#bun-and-deno) of the runtime in October 2027. |
| Cloudflare Workers | Not promised | [One test](recipes/cloudflare-workers.md#what-ci-checks) bundles the package with Wrangler 4.177.0 and runs it in the local Workers runtime. |
| Vercel Functions | Not promised | CI does not deploy to Vercel. We ran [a stress test](#stress-test-on-vercel-and-cloudflare) there once. [What to look out for](#vercel-and-other-serverless-functions) |
| React Native | Not promised | Nothing runs React Native. We ran [the guide](recipes/react-native.md#what-we-checked) on one Android phone. |
| Operating system | Ubuntu 26.04 and Windows | The test suite on both. The installed package on Ubuntu. |
| Browser | Chrome 119, Firefox 124 and Safari 17.4, or later | [CI](../.github/workflows/ci.yml) runs the Chromium, Firefox and WebKit builds pinned by Playwright weekly, on request and for changes to the source, packed checks or build setup. See the [manual checks near the minimums](../engineering/toolchain-baseline.md#browser-minimums). |
| Broker | Any MQTT 5 broker | Eclipse Mosquitto 2.0.22 and EMQX 6.1.1. [Packed broker checks](packed-broker.md) |
| TypeScript | 7.0.2 or later | 7.0.2 and 7.1.2 |
| Bundler | Any that reads `exports` in `package.json` | Vite 8 for browsers and for server-side rendering |
| Module format | ES modules. CommonJS can use `require()` on every supported Node version. | The packed test loads each entry with `require()` and `import()` in both orders and checks that they return the same module. |

## Older browsers

The package uses current built-ins and ships no fallbacks. An older browser can connect and then lose the session at its first ping with `Promise.withResolvers is not a function`. If your application needs an older browser, load polyfills for [`Promise.withResolvers`](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Promise/withResolvers) and [`AbortSignal.any`](https://developer.mozilla.org/en-US/docs/Web/API/AbortSignal/any_static) before importing the package. Versions below the table are not supported, even with these polyfills.

## System sleep

[The Linux sleep check](system-sleep.md) ran Node, Electron main and a visible renderer through suspend and resume in a KVM guest. It needs KVM and runs outside CI. A reconnecting client can keep a live session through a short sleep, or it can need a new connection. Use a wake notification to [check it promptly](recipes/electron.md#wake-after-sleep).

## Bun and Deno

The package has no code for these two runtimes. They work because they offer the Node modules that it uses. The programs cover TCP, reconnecting, resuming a session, QoS 2, requests, the Will, and the [session file](session-file.md) and the [outbox](outbox.md) after a SIGKILL. A failure there blocks a merge, as it does in Node. "Not promised" means that a new version of Bun or Deno can break the client, and that only the version above is tested.

The Deno team joined Cloudflare on 9 October 2026. It promised [one more year of fixes](https://deno.com/blog/cloudflare) and then ends its development of the runtime. Choose Node or Bun for a new project. We remove the Deno test when keeping it costs work.

Deno asks for permissions. `--allow-net` is enough for `createTcpClient`. `durable-mqtt/ws` also needs `--allow-env=WS_NO_BUFFER_UTIL`, because the `ws` package reads that environment variable. A session file and an outbox need `--allow-all`, which turns the [sandbox of Deno](https://docs.deno.com/runtime/fundamentals/security/) off. With read and write permissions alone, Deno 2.9.10 does not accept the file address with which the client keeps SQLite from creating an empty database.

## Browser and Node workers

- **In a browser**, `durable-mqtt/browser` works in a dedicated worker as it does in a page. CI runs the same session in both in Chromium. A page that is suspended also suspends its workers, so the notes on the [page lifecycle](page-lifecycle.md) still apply. `watchPageLifecycle` does nothing in a worker, which has no `window` and no `document`. Listen for `visibilitychange`, `pageshow` and `resume` in the page and post a message to the worker when the page returns. The worker then calls `ping()` on a connected session, or `retryNow()` on a client that waits for its next attempt.
- **In Node**, a client works in a `worker_threads` worker. `openSessionFile` and `openOutbox` start a worker of their own, so SQLite does not block the thread that calls them.

## Cloudflare Workers

`durable-mqtt` and `durable-mqtt/browser` work in a Worker and in a Durable Object. [The guide](recipes/cloudflare-workers.md) has a program that publishes for each request, and lists the differences from Node. The most important one is that a Worker takes only `tls: {}`. Vite+ and Void build for Workers with the same export condition. We have not tried them.

"Not promised" means the same as for Bun and Deno. In addition, CI deploys nothing. We ran [a stress test](#stress-test-on-vercel-and-cloudflare) on Cloudflare once.

## Vercel and other serverless functions

A Vercel Function on the Node runtime can use every entry except the [session file](session-file.md) and the [outbox](outbox.md), because an instance and its files can disappear at any time. The program for [Cloudflare Workers](recipes/cloudflare-workers.md#publish-a-reading-for-each-request) shows the pattern: open a connection for the request, await the PUBACK, disconnect and then answer. The `tls` settings of Node work there.

- Choose Node 24 or 26. Vercel [picks the minor version itself](https://vercel.com/docs/functions/runtimes/node-js/node-js-versions). The client needs 24.24.0 or 26.13.0, or a later one in the same line, so log `process.version` once.
- Give each request its own `clientId`. [One instance can run several requests at the same time](https://vercel.com/docs/fluid-compute), and a broker closes the older of two connections with one identifier.
- With Fluid compute, the default of Vercel, a function ends [after 300 seconds](https://vercel.com/docs/functions/configuring-functions/duration). The paid plans can raise that limit, but no plan removes it, so a function cannot stay subscribed. Run a subscriber as a normal Node process.
- The Edge runtime has no TCP sockets. Vercel [advises against it](https://vercel.com/docs/functions/runtimes/edge).

## Stress test on Vercel and Cloudflare

On 1 January 2027 we deployed the package to a Vercel Function on Node 24.24.0, a Worker and a Durable Object, all on free plans. CI does not repeat this.

Against a public broker, each of the three exchanged messages at QoS 0, 1 and 2 over TCP, TLS and a secure WebSocket. The other runs used our own Mosquitto 2.0.22 over a secure WebSocket. Except in the run with 200 requests, the program counted the messages that came back. In the first three runs of the table it also checked their order, their length and some of their bytes, and every byte of the 900 KB messages.

| Run on each platform | Result |
| --- | --- |
| 20,000 messages of 256 bytes at QoS 0, 2,000 at QoS 1 and 1,000 at QoS 2, each as fast as possible | All arrived once and in order. |
| 12 messages of 900 KB at QoS 1 | All arrived. |
| 40 sessions at the same time in one request | All worked. One function on Vercel also held 300. With 100 sessions in one Worker request, [50 worked](recipes/cloudflare-workers.md#what-we-checked-on-cloudflare) on the free plan. |
| 200 requests, 50 at a time, that connect, publish at QoS 1 and disconnect, on Vercel and in the Worker | The broker confirmed every message. |
| 3,750 messages at QoS 1 and 3,750 at QoS 2 from a [reconnecting client](reconnect.md#resuming-the-session) with `resume`, `cleanStart: false` and a new Client Identifier, while the broker restarted three times and froze for 10 seconds | Each reconnection resumed the session and nothing was lost. Without `cleanStart: false`, [Mosquitto can forget the session](packed-broker.md#a-session-that-mosquitto-forgets). QoS 2 delivered each message once. QoS 1 repeated 25 to 45 messages, which [MQTT allows](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html#_Toc3901236). |
| 265 seconds at QoS 1, on Vercel with 300 messages per second and in the Durable Object with 100 | All 79,500 and 26,500 messages arrived once. On Vercel the process grew to about 155 MB in the first two and a half minutes and then stayed there. |
| 265 seconds at QoS 2 in the Worker with 60 messages per second | Cloudflare stopped the Worker after 69 seconds with error 1102. In a second run its log named [the limit on CPU time](recipes/cloudflare-workers.md#what-we-checked-on-cloudflare). |

With 30 messages on their way at QoS 1, the broker confirmed about 8,500 per second from Vercel and about 225 from Cloudflare. Do not read this as a comparison of the platforms. Vercel ran in the same region as the broker. From Cloudflare the median message took about 130 ms to come back, and from Vercel about 3 ms.

## React Native

`durable-mqtt` works in React Native over the WebSocket of a native module. [The guide](recipes/react-native.md) has the transport, the handler for the return to the foreground and the list of entries that work. We ran it on one Android phone with React Native 0.89.1. "Not promised" means the same as for Bun and Deno. In addition, CI does not run it at all, and nobody has tried iOS or Expo. On Android the module [refuses a private certificate authority](recipes/react-native.md#connect-with-tls).

`createBrowserClient` does not work there. The WebSocket of React Native 0.89.1 [declares `bufferedAmount` and never sets it](https://github.com/facebook/react-native/blob/v0.89.1/packages/react-native/Libraries/WebSocket/WebSocket.js). The client needs that count to [limit the bytes that wait](native-write-reserve.md) on a slow connection, so `connect()` rejects with `ERR_MQTT_TRANSPORT` and names the property. Do not set it to 0 yourself. The limit would then never apply, and the memory of the application could grow without a bound.

[MQTT.js](https://github.com/mqttjs/MQTT.js) documents React Native too, and connects over that WebSocket.

## Left out

| Feature | What to use |
| --- | --- |
| MQTT 3.1.1 | [MQTT.js](https://github.com/mqttjs/MQTT.js). A client for 3.1.1 could come later as an entry of its own without breaking this one. |
| Callbacks in place of promises | `util.callbackify` in Node. |
| Command line tool | `mosquitto_pub` and `mosquitto_sub`, or the tool of MQTT.js. |
| WeChat and Alipay mini programs | [A byte transport](public-types.md#custom-transport-contract) over the socket of the platform. Nobody has tested one. |
| SOCKS proxies | An agent for WebSocket or a byte transport for TCP. [Connect through a SOCKS proxy](tcp-tls.md#connect-through-a-socks-proxy) |
| Unix sockets, QUIC and other transports | A byte transport too. [Adapt a Node stream](recipes/using-custom-transports.md) |

[The decision](../engineering/design-decisions.md#one-protocol-version-and-one-calling-style) has the reasons.

## Versions

The package follows semantic versioning. While the version starts with 0, a minor release can change the public API or raise a minimum in this table. [The changelog](../CHANGELOG.md) says so.

## Help and fixes

One person, David Kaminski, maintains this project in their free time and approves every release.

- **Bugs and questions.** Open an [issue](https://github.com/dvkam/mqtt/issues). Remove credentials and private payloads first. There is no promised response time.
- **Security problems.** [Report them privately](../.github/SECURITY.md) and not in an issue.
- **Fixes.** They go into the newest version only. An older version gets no separate fix.
