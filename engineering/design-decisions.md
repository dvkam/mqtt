# Design decisions

This file records decisions about the public API and the package layout. Unless an entry says otherwise, the repository owner, dvkam, made each choice or accepted it by asking for the reviewed work to be merged. Most questions came up in a working session outside GitHub, so this file is the first written record of their options and trade-offs. In each table, "recommended" marks the option the question recommended. Nine of the ten choices with a recommendation followed it. The four entries for #147, #150, #161 and #152 were decided together. The three entries of 16 November were answered together, so their order among themselves means nothing.

Each entry gives the question, the options, the choice, the stated reason, any consequences the author of this file adds, and what follows. Several entries describe steps of the [#171 plan](https://github.com/dvkam/mqtt/issues/171#issuecomment-6912613511) that had not been merged when the entry was written. The status line says which.

To add a decision, put a new entry at the top with the same parts. Do not rewrite old entries. When a follow-up lands, append a line "Update, <date>: ..." to the entry. An earlier decision about the repository itself is in [base-decision.md](base-decision.md).

Two terms used below:

- The inbound rules are what the client does with each packet the broker sends: which packet types it accepts, how it shapes QoS 0 and QoS 1 messages, how it handles AUTH, and how it closes. At 351f172 the Node clients apply them in `src/nodePacketListener.ts` and `src/nodePacketInput.ts`, and the browser client has its own in `src/browserClient.ts` and `src/browserTransport.ts`.
- A packet-level seam is a public hook for a custom transport that sends and receives decoded MQTT packets instead of bytes.

## Engineering notes outside the guides

On 2 January 2027 the owner decided to move the engineering notes out of `docs` before the first release. A review of the package had found that the guides were hard to read, because experiments, test descriptions and design history stood between them.

| Option | Consequence |
| --- | --- |
| Keep everything in `docs`. | No link changes. A reader has to find the guides among the notes. |
| Delete the notes. | `docs` is short. The reasons for past decisions are then only in the git history. |
| Move the notes to `engineering` (chosen). | `docs` holds guides, and the decisions and their evidence stay in the repository. Links from outside to the old paths stop working. |

The notes move before the release because npm keeps the README of a published version, and the README links to some of them.

## Unknown option names are an error

On 2 January 2027 the owner decided that the client rejects an option name that it does not know from 1.0 on. Before, it ignored such a name. A caller who wrote `keepalive` or `clean` as in MQTT.js got a connection with the default values and no report.

| Option | Consequence |
| --- | --- |
| Ignore the name and only document it. | Nothing to ship. A typing error stays hidden in JavaScript and in a TypeScript variable. |
| Report it to `onDiagnostic` in 1.0 and reject it in 2.0. | No call stops working. A caller with a typing error has probably set no observer. |
| Reject it from 1.0 on (chosen). | The caller sees the mistake at the first call. An object with fields of its own has to be taken apart first. Each client bundle grows by 1.2 to 1.5 KB before compression. |

A release can drop a check later without breaking a caller, but it cannot add one. So 1.0 checks every call of the client and its helpers that takes options, with one exception. `publish()` accepts a received message as its options and runs for every message, so it never gets the check.

MQTT 5 does not define client options. It shows what an ignored name costs: with the default Clean Start the broker discards the session ([section 3.1.2.4](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html)), and without No Local a client receives its own messages (section 3.8.3.1). Paho JavaScript 1.1.0 also throws for an unknown name. MQTT.js 5.18.1 and `ws` 8.23.4 ignore it. The [options guide](../docs/options.md) lists the checked calls.

## A QoS 0 publish settles after its write

On 29 December 2026 the agents kept the moment at which the promise of a QoS 0 publish settles. The owner has not confirmed this choice yet. A loop that awaits each publish needed [more CPU time than with MQTT.js](../docs/measurements.md#awaited-qos-0-publishes), because awaiting one publish at a time gives each message its own write. The client can combine small publications sent in the same turn.

| Option | Consequence |
| --- | --- |
| Settle once the socket took the bytes (chosen). | A write that fails rejects its publish. A loop that awaits each message pays for one write each time. |
| Settle once the packet is in the client's buffer. | A loop can share writes. The promise does not report a write that fails later. A service that forwards a QoS 1 message at QoS 0 can acknowledge it while the forwarded copy is only in memory. A loop can also run without returning to the event loop, which delays received messages and timers. |
| Add an option for the earlier promise. | Both are possible, with one more setting to explain. It can come after 1.0 without a breaking change. |

[MQTT 5 section 4.3.1](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html) defines no acknowledgment for QoS 0 and does not say when a client reports success. The `onSuccess` callback of `MQTTAsync` in Paho C and the delivery callbacks of Paho Java and HiveMQ follow the write. MQTT.js and Opifex can report success as soon as the stream accepts the packet. The [publishing guide](../docs/publishing.md#when-a-qos-0-publish-settles) shows how to send groups.

## One write for the acknowledgments of a burst

On 29 December 2026 the agents changed when a client writes the PUBACK of a received message. The owner had asked for a client that uses much less CPU time. A profile of a burst of QoS 1 messages showed one system call for each PUBACK, and each handler waited for the PUBACK write of the message before it.

| Option | Consequence |
| --- | --- |
| Write each PUBACK before the next handler starts. | At most one finished message lacks its PUBACK when the connection breaks. A burst of 32 messages costs 32 writes. |
| Collect the PUBACKs for a fixed time. | The fewest writes. A single message waits for the timer, and a broker at its Receive Maximum waits with it. |
| Write together the PUBACKs of the handlers that finish one after the other without waiting for I/O (chosen). | A burst needs one write. The PUBACK of a single message waits for at most a few microtasks. More finished messages can lack their PUBACK when the connection breaks. |

[MQTT 5 section 4.6](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html) requires PUBACKs in the order of the publications (MQTT-4.6.0-2). It says nothing about the write that carries them. MQTT.js 5.18.1 also starts the next message before a PUBACK is on its way, but it writes each PUBACK on its own.

A broker sends a message again when its PUBACK did not arrive, so a lost connection can now repeat every message of the burst that was not acknowledged. The Receive Maximum, 16 by default, still bounds that number. At QoS 1 a handler had to accept repeated messages before. With a session file the client still commits a finished QoS 2 delivery at once, and only its PUBREC waits for the PUBACKs before it.

One write carries at most 16 KiB of PUBACKs, the limit of a [joined WebSocket message](#several-packets-in-one-websocket-message). When the write budget has no room for all PUBACKs that wait, the client writes the first of them. The others stay in the Receive Maximum until a later write takes them. A group always leaves room for a DISCONNECT behind it, because a broker that gets none can publish the Will. [Measurements](../docs/measurements.md#joined-acknowledgments)

## Several packets in one WebSocket message

On 29 December 2026 the agents chose how the two WebSocket clients send a burst. [#157](https://github.com/dvkam/mqtt/issues/157) left this open when it joined the writes of one turn over TCP.

| Option | Consequence |
| --- | --- |
| One WebSocket message for each packet. | The broker sees the simplest input. Each small publication pays for a whole message. |
| Send the first packet at once and join the rest of the turn (chosen). | A single publication leaves as early as before. A burst needs two messages, and the client copies the joined packets once. |
| Join every packet of the turn. | One message instead of two for a burst. Every single publication waits for the end of the turn. |

Update, 29 December 2026: after a turn with several packets, the first packet of the next turn waits with the rest. A repeated burst of less than 16 KiB then needs one write, unless the write budget needs room earlier. A client that sends one packet in each turn still sends it at once. When a single packet follows a burst, it waits until its turn ends. A connection that ends with an error first hands the waiting packets to the socket, because one of them can be the PUBACK of a message that its handler finished.

The waiting first packet counts against the write budget too. A WebSocket client in Node with a small `maxBufferedBytes` and no `reservedControlBytes` can therefore refuse a later packet of the same turn that it accepted before, and a refused control packet ends the session. With the defaults, less than 16 KiB wait and 128 KiB stay free for control packets. [Measurements](../docs/measurements.md#one-write-for-the-packets-of-one-turn)

[MQTT 5 section 6.0](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html) allows several packets in one message and forbids the receiver to assume that packets start with a frame (MQTT-6.0.0-2). MQTT.js 5.18.1 joins the packets that wait in its stream, through `writev` in `BufferedDuplex`, and sets no limit for the joined message. The TCP and TLS clients follow the same rule as the WebSocket client in Node. Their packets usually lie next to each other in memory, and then one view covers them without a copy. [Measurements](../docs/measurements.md#one-write-for-the-packets-of-one-turn)

On 30 December 2026 the browser client started sending the first joined message of a turn as soon as it holds eight chunks. A chunk can be one packet or a group of acknowledgments. The broker can start work before the page finishes publishing the burst. Sending every eight chunks cost too much CPU on a phone when the page only published, so later messages use only the byte limit. Since 31 December 2026 the group of eight also needs a message from the broker since the previous turn that wrote, because a page that only publishes at QoS 0 gains nothing from the extra write. The [measurements](../docs/measurements.md#when-the-browser-sends-a-burst) did not show a consistent gain in Node, so its clients still limit joined writes by bytes alone. All clients still let the first chunk wait after a burst.

The limit of 16 KiB for a joined message is ours. It bounds the copy, and a broker can limit the length of a message. A packet that is longer travels alone and at once. The packets that wait count against the write budget. The WebSocket clients do not send them early to make room for another packet, because application code that runs inside the socket's write could then publish ahead of it. No application code runs inside a write of the TCP and TLS clients, so they send the waiting packets first when the budget has no room for the next one. Less than 16 KiB ever wait. In Node, the system often took earlier packets at once. A publication that nearly fills the write budget can now be refused when smaller ones of the same turn still wait, also with the default budget of 1 MiB. It fits in a later turn, and `wait: true` waits for that. A caller that publishes and then keeps the thread busy delays the packets that still wait to be joined until its turn ends. [Measurements](../docs/measurements.md#websocket-bursts)

## Only a client that has the session state continues a session

On 28 December 2026 the owner chose what happens to `adoptBrokerSession` before version 1.0. With the option, a new state continued a session that an earlier process had left at the broker. MQTT-3.2.2-4 requires a client without session state to close the connection when CONNACK says Session Present, so the profile listed that rule as partial.

| Option | Consequence |
| --- | --- |
| Keep the option and document it as an exception. | A restarted process keeps its queued messages. The rule stays partial, and a QoS 2 publication can be lost without an error. |
| Remove the option now. | The rule holds. Until a file exists, no restarted process can continue its session. |
| Build the [session file](../docs/session-file.md) first, then remove the option (chosen). | The rule holds, and a process on Node continues its session with its unfinished exchanges. A reloaded browser page starts a new session. |

The owner asked to cover the rule in full. The option existed because the state could not survive a restart. A state that starts empty does not know the Packet Identifiers that the broker still holds, and the broker discards a new QoS 2 publication under one of them (MQTT-4.3.3-10).

With `clean: false`, MQTT.js 5.18.1 takes a session as resumed whenever CONNACK says Session Present, also when its stores are empty after a restart. Its `connect` event carries the CONNACK, but no error says that the state is missing.

The client also loses the unused byte format of the earlier journal design, `src/journalFormat.ts`. The session file uses SQLite instead. [Reconnecting](../docs/reconnect.md#a-session-that-the-state-does-not-hold) says what a client does without the state.

## The result of a publication

On 28 December 2026 the owner chose to return the broker's answer from `publish()`. The question was how an application could tell when the broker found no matching subscribers.

| Option | Consequence |
| --- | --- |
| Keep `Promise<void>` for all three levels. | Existing callbacks keep their types, but the client discards the difference between success codes 0 and 16. |
| Return the answer at QoS 1 and 2 (chosen). | Applications can inspect the reason and properties. A callback that needs `Promise<void>` must discard the value. |

The owner gave no separate reason. [MQTT 5 sections 3.4.2.1 and 3.5.2.1](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html) allow the broker to report No matching subscribers in PUBACK and PUBREC. At QoS 2, waiting for PUBCOMP preserves the completion point. Using its reason code would lose the answer in PUBREC. QoS 0 has no answer to return.

[MQTT.js](https://github.com/mqttjs/MQTT.js/blob/main/src/lib/client.ts) types `publishAsync()` as a packet or `undefined`. [HiveMQ's Java client](https://github.com/hivemq/hivemq-mqtt-client/blob/master/src/main/java/com/hivemq/client/mqtt/mqtt5/message/publish/Mqtt5PublishResult.java) exposes PUBACK or PUBREC and can expose the full QoS 2 exchange. We use one [result](../docs/publishing.md#the-brokers-answer) for both acknowledgments.

## Separate limits for connecting and for handlers

On 28 December 2026 the owner chose how long a connection attempt and a message handler may take. Both shared `timeoutMs`, 3 seconds by default, with every other operation.

| Option | Consequence |
| --- | --- |
| Keep one `timeoutMs`. | One option to learn. A slow link never connects, a handler that needs 4 seconds ends the session and gets the message again, and raising the value hides a dead connection for longer. |
| `connectTimeoutMs` and `handlerTimeoutMs` beside `timeoutMs` (chosen). | Each limit fits what it covers. An application that relied on the 3 seconds to end a hung handler must set `handlerTimeoutMs`. |

The owner approved a longer limit for connecting and a longer one or none for handlers. The values are ours. `connectTimeoutMs` is 30 seconds, as `connectTimeout` is in MQTT.js. It covers the whole attempt until CONNACK, and `context.signal` tells a custom transport when it passed. `handlerTimeoutMs` has no default. MQTT 5 names no time in which a receiver must acknowledge a message, and [section 4.4](https://docs.oasis-open.org/mqtt/mqtt/v5.0/os/mqtt-v5.0-os.html) lets a broker send it again only on a new connection, so a slow handler breaks no rule. MQTT.js waits for `handleMessage` without a limit too. The cost is a handler that never settles: it blocks the QoS 1 and QoS 2 messages after it, and only `handlerTimeoutMs` makes that visible. See [the three limits](../docs/deadlines.md).

## TLS options for Node WebSocket

On 28 December 2026 the owner chose where an application supplies the TLS settings of a Node WebSocket.

| Option | Consequence |
| --- | --- |
| Keep the TLS fields beside `url`. | Existing calls keep working, but switching from TCP requires moving each setting. |
| Put the fields in `tls` (chosen). | Both factories take one TLS object. Existing WebSocket callers must move their settings. |

The owner gave no separate reason. A misplaced authority could silently change which certificates the client trusts. TypeScript rejects the old fields and `connect()` points JavaScript callers to `tls`. The browser still manages its own certificates. See [TLS](../docs/tcp-tls.md).

## The package is called `durable-mqtt`

Decided by the owner on 29 December 2026 for [#24](https://github.com/dvkam/mqtt/issues/24).

The name `mqtt` on npm belongs to MQTT.js, so this package needs its own. `durable-mqtt` was free that day. It says what sets the client apart: a session file, an outbox and acknowledgment after the handler keep messages across lost connections and restarts.

What follows: every import starts with `durable-mqtt`. The repository keeps its name. Entries below that describe removed modules, such as `mqtt/websocket` and `mqtt/legacy`, keep the names that these modules had. Recorded measurements call this client `mqtt`.

## One package with an entry for each platform

Written on 28 December 2026 for [#5](https://github.com/dvkam/mqtt/issues/5). The package already has this layout, and [the move of `ws`](#ws-moves-to-its-own-entry-durable-mqttws) and other entries below record the owner's choices about parts of it. The comparison with split packages was not put to the owner as a question. It can change until the first release.

Question: does each transport get a package of its own?

| Option | Trade-off |
| --- | --- |
| One package with the entries `durable-mqtt`, `durable-mqtt/browser`, `durable-mqtt/ws`, `durable-mqtt/portable` and `durable-mqtt/codec` (chosen) | One version covers the session core and every transport, so they always match. An application downloads the files of all platforms, but a bundle holds only what it imports. |
| A core package and one package for each transport | An application installs only its transport. Each fix in the core needs releases that fit together, and an install can hold two versions of the core. Two copies of `MqttError` would exist then. |
| One entry that chooses the transport from the URL, as MQTT.js 5 does | One import for all platforms. The bundle then has to hold every transport, or the package has to load it at run time. |

Reason, given by the author of this file: splitting saves disk space and nothing in a bundle. The tarball has about 180 KB and unpacks to about 710 KB with all platforms. The package has no runtime dependency, and `ws` is an optional peer that only `durable-mqtt/ws` loads. A browser application that reconnects has about a third of the size of one with MQTT.js 5.18.1. [Packed bundle sizes](../docs/bundle-size.md)

Other clients decided this in different ways:

- MQTT.js 5.18.1 ships one package with one entry for the client, and also exports its build directories. The `browser` condition selects a prebuilt bundle. The [plan for version 6](https://github.com/mqttjs/MQTT.js/issues/2038) has a package for each transport in one repository. The plan counts about 75 packages in an install, so moving a transport out removes dependencies there. Here it would remove none.
- u8-mqtt 0.6.7 and Opifex 2.4.7 each ship one package with an entry for each platform or role, as this one does.

The parts of the contract, with the reason for each:

| Part of `package.json` | Reason |
| --- | --- |
| `type: module` and `default` last | With only an `import` condition, TypeScript in `nodenext` mode accepted a CommonJS import that failed at run time. Both `require()` and `import()` now reach the same ES module in one installation. Every supported Node version can [load it synchronously](https://nodejs.org/api/modules.html#loading-ecmascript-modules-using-require), so the entry and its static dependencies must stay free of top-level `await`. The session file worker runs in a separate thread and can still use it. |
| `exports` names the entries and nothing else | A path inside `dist` fails with `ERR_PACKAGE_PATH_NOT_EXPORTED`, so files can move without breaking an application. No deep import is public. MQTT.js and u8-mqtt export their build directories. |
| `browser` before `types` and `default` in the root entry | Conditions match in order. A bundler for browsers gets a module that throws and names `durable-mqtt/browser`, instead of an error about `node:net`. Node's documentation recommends `types` first. Here `browser` comes before it, so that TypeScript with the `browser` condition reads the declarations of that module and not those of the Node entry. |
| `types` before `default` in every entry | TypeScript uses the first condition that matches. |
| `workerd` first in the root entry | Wrangler selects `workerd`, `worker` and `browser`, so a Cloudflare Worker would get the module that throws. [The decision](#cloudflare-workers-get-a-tcp-client-of-their-own) explains the module it gets instead. |
| `workerd: null` in `ws`, `outbox` and `session-file` | These entries cannot work in a Worker. Wrangler names the import when it builds, and not when a request arrives. |
| `types` and `default` inside one `default` in `ws`, `outbox` and `session-file` | The two `null` conditions have to come before `types`. With `types` first, TypeScript with the `workerd` condition accepted `durable-mqtt/ws`. publint wants `types` to be the first key of its object, and the nested object meets both. |
| `react-native` before `browser` in the root entry | Metro selects `react-native`, and for the web `browser` too. An application for both then gets one client. [The decision](#react-native-gets-the-portable-client) explains which. |
| `react-native: null` in `ws`, `outbox` and `session-file` | These entries need Node. Metro then names `durable-mqtt/ws`. Without it Metro names `node:tls`, `node:path` or, for the outbox, a syntax error in a file of this package. |
| `sideEffects` lists `browserRoot.js` only | A bundler may drop every other module that an application does not use. Without this entry it could drop the module whose only purpose is to throw. |
| `engines` with `^24.24.0 \|\| ^26.13.0` | CI runs the tests on both minimums. An odd release or a later major version is not tested, so the range leaves it out. |
| `packageManager` with `pnpm@12.31.0` | Every checkout and CI job installs with the same version. It does not affect an application that installs the package. |
| `scripts` for building, testing, types, lint and format | CI and contributors run the same commands. No script runs when an application installs the package. |
| `files` with `dist` | npm adds the README, the license and the manifest. Sources and tests stay in the repository. Source maps are not built, because they would name sources that the package does not contain, and Vite warns about each such map. A map that an earlier build left in `dist` is excluded too. Without maps, `node --enable-source-maps` reports a line in `dist`, such as `dist/portable.js:62:15`, where it used to report `src/portable.ts:179:11`. The JavaScript keeps its comments and names. |

The package has no command line tool. MQTT.js ships one in the library, and its plan for version 6 moves the tool to a package of its own because its dependencies reach every application.

What follows: the packed checks install the tarball and compare its files, entries, declarations and bundle sizes with this contract.

## One protocol version and one calling style

Written on 29 December 2026 for [#19](https://github.com/dvkam/mqtt/issues/19). The owner wanted the open question of compatibility settled before 1.0. The author of this file chose the options below. The owner can still change them, because each one can be added after 1.0 without breaking an application.

Which parts of the reach of MQTT.js does 1.0 have to match?

| Candidate | Decision | Reason |
| --- | --- | --- |
| MQTT 3.1.1 | Later, if applications ask for it | The options, results and errors of this client carry MQTT 5 properties and reason codes, which 3.1.1 does not have. An entry of its own would keep both types honest. MQTT.js 5.18.1 speaks both versions with one set of types. |
| Callbacks | No | Every asynchronous operation returns a promise. A second style would need overloads and tests of its own for each of them. |
| Command line tool | No | [The package layout](#one-package-with-an-entry-for-each-platform) explains why. |
| Bun and Deno | Tested, not promised | The packed programs run there without a change to the public API, and testing one fixed version of each takes about 20 seconds. [The Deno team ends its development](https://deno.com/blog/cloudflare) in October 2027, so Deno gets no further work. MQTT.js does not mention either runtime in its README or its `package.json`. |
| Browser worker | Supported | `durable-mqtt/browser` needs only `WebSocket` and timers, which a worker has. |
| Mini programs | No | MQTT.js supports WeChat and Alipay. We have no device or account to test them. The byte transport lets an application supply that socket. |
| Other transports | Through the byte transport | [A packed program](../test/packed/custom-transport.mjs) runs a session over an application's own stream. |

What follows: CI runs [the packed programs](../test/packed/runtimes.sh) in one version of Bun and one of Deno. The table in [Supported platforms](../docs/support.md) says what is promised.

## Cloudflare Workers get a TCP client of their own

Written on 29 December 2026. The owner asked for Cloudflare Workers in 1.0. The author of this file chose the options below. The owner can still change them.

The Workers runtime implements `node:net` and `node:tls`, so the Node client runs there. Its `node:tls` ignores a certificate authority, a client certificate, a server name and a minimum version. The connection opens anyway, and the application does not learn that its setting had no effect.

| Option | Trade-off |
| --- | --- |
| Map the condition `workerd` to the Node entry | No new code. An application that pins its own certificate authority would connect to any host with a public certificate and never notice. |
| Map it to a module that checks `tls` and then calls the Node client (chosen) | `createTcpClient` keeps its name and every option except the settings of `tls`. It accepts `tls: {}` and throws for each setting that Workers ignore. Node and browser bundles do not contain the module. |
| Write a transport over the `connect()` function of Cloudflare | It would need a second implementation of flow control and closing, and gives the same TLS settings as `node:tls`. |
| Offer only the WebSocket client | Many brokers have no WebSocket listener. |

Other clients: Wrangler selects the browser build of MQTT.js 5.18.1. In the same runtime that build sent and received over a WebSocket, and could not connect to an `mqtt://` address.

What follows: [a packed check](../test/packed/cloudflare.ts) runs the program of [the guide](../docs/recipes/cloudflare-workers.md) in the Workers runtime. A new setting that Workers start to honor can be accepted later without breaking an application.

## React Native gets the portable client

Written on 30 December 2026. The author of this file chose the options below. The owner can still change them.

Metro 0.88.2, the version in React Native 0.89.1, selects the condition `react-native`, and `import` or `require` for the kind of import. Before this change `import 'durable-mqtt'` led to the Node entry, and Metro failed on `node:tls`.

| Option | Trade-off |
| --- | --- |
| Document `durable-mqtt/portable` only | No change to the package. The import that every other platform uses fails with an error about a Node module. |
| Map the condition `react-native` to the portable client (chosen) | The root entry works, and an application can still import `durable-mqtt/portable`. Both names load one module. `durable-mqtt` has no `createTcpClient` for this condition, and TypeScript reports that, because the configuration of React Native sets the same condition. |
| Map it to a module with a `createTcpClient` over `react-native-tcp-socket` | The shortest program. The client would have an optional native dependency that no test in CI covers, and version 6.4.5 of that module leaks threads and can crash. The guide has a transport as code to copy instead. |

The guide needs one transport that an application can copy. We ran the candidates on one phone with Android 11:

| Option | Trade-off |
| --- | --- |
| A transport over `react-native-nitro-websockets` 1.5.0 (chosen) | It counts the unsent bytes. The application had 25 threads before 100 connections one after another and 26 afterwards. The broker needs a WebSocket listener. An unknown host name fails only at `connectTimeoutMs`. On Android the module trusts the certificate list that it contains, not the one of the system. |
| A transport over `react-native-tcp-socket` 6.4.5 | It reaches a broker without a WebSocket listener. Each opened connection left two threads behind, 200 after 100 connections. The application crashed when an attempt ended before the native socket existed. |
| `createBrowserClient` over a class with the interface of the standard WebSocket | The application would replace the global `WebSocket` or wrap the module in a class. That class is as long as the transport, and the client would still see a browser that is none. |

`createRequester` and `scram` need Web Crypto, which React Native does not have. Both throw `ERR_MQTT_INVALID_ARGUMENT` when the application calls them and name the missing function. The client brings no replacement, because random numbers that somebody can guess would let others answer a request. An application chooses its own polyfill.

Other clients: MQTT.js 5.18.1 has the condition `react-native` too, before `browser`. It selects the bundle that browsers get, which connects over a WebSocket.

## Wait for capacity on the publish call

Written on 28 December 2026 for [#154](https://github.com/dvkam/mqtt/issues/154). These options were not put to the owner. The pull request author chose the API below. The owner has not accepted it yet.

How can a producer wait for capacity without retrying on a timer?

| Option | Trade-off |
| --- | --- |
| `session.whenWritable(signal?)` | The client does not know how many bytes the next packet needs. Several producers can wake for the same place. |
| `publish(topic, payload, { wait: true, signal })` (chosen) | The client knows the packet size and can hold the next place for the oldest caller. It must bound the waiting data and handle cancellation. |
| Both | A producer can ask about readiness before it builds a packet. It still has to handle losing the place to another producer. |

The default remains rejection. Waiting calls have [separate limits on count and wire bytes](../docs/outgoing-admission.md#waiting-for-admission). The same option covers the native write budget. A writer can report a drain. The browser client checks its buffered amount on a timer only while blocked.

Update, 2 January 2027: the owner accepted the `wait` option and its default of false. A later change from rejecting to waiting breaks fewer applications than the other way round. The error now names the full limit and the option.

## Handlers can overlap while acknowledgments stay in order

This updates the earlier [Receive Maximum decision](#the-caller-sets-the-inbound-receive-maximum-and-handlers-still-run-one-at-a-time) for [#158](https://github.com/dvkam/mqtt/issues/158).

Receive Maximum controls what the broker can send. It cannot say whether application effects may finish out of order. The client keeps serial delivery by default. Importing `parallel` from `durable-mqtt/delivery` opts into a separate work limit and lets bundles omit the coordinator when the application keeps the default.

One message occupies one place across all matching handlers until they settle. A finished delivery frees a place while its reply waits. An earlier failure ends the connection and prevents later acknowledgments. MQTT-4.6.0-2 and MQTT-4.6.0-3 require order separately by level. One writer preserves both orders and the existing order across levels. A stalled QoS 2 commit can therefore hold back a QoS 1 reply. See [parallel delivery](../docs/qos1-receive.md#parallel-delivery).

## A batch is a handler, not a delivery mode

Written on 29 December 2026 (UTC), for [#118](https://github.com/dvkam/mqtt/issues/118).

`batch()` returns an ordinary message handler. The client does not know about batches, so it needs no new rule for acknowledgments, and every place that takes a handler takes a batch. `parallel(n)` already lets several messages wait for their handlers and sends PUBACK and PUBREC in order (MQTT-4.6.0-2 and MQTT-4.6.0-3).

- **One batch at a time.** Batches that overlap could store a later message before an earlier one. The next batch fills in the meantime, so a slow store gets larger batches.
- **A failure also fails the waiting batches.** Otherwise a later message would take effect before the failed one arrives again.
- **No limit in bytes.** `maxItems` and `maxWaitingItems` count messages, and `maxPacketBytes` limits each one. A limit in bytes would need a second rule for a message that is larger than the limit.
- **`maxWaitingItems` covers every QoS.** The Receive Maximum does not limit QoS 0. It limits QoS 1 and QoS 2 for one connection only, and a batch that hangs outlives its connection. The error is `ERR_MQTT_RECEIVE_LIMIT`, so a reconnecting client tries again after its delay instead of stopping.

## Requests use the connection of the application

Written on 29 December 2026 (UTC). The guide is [Request and response](../docs/request-response.md).

`durable-mqtt/request` is a module over the public client. The client does not know about it.

- **One connection.** A second one would need another Client Identifier, which many brokers and quotas do not give. The price is a request inside a QoS 1 or QoS 2 handler. MQTT 5 section 4.9 allows a broker to hold back its answer until that handler is acknowledged. The guide says so, and an application can pass a separate client.
- **The caller names the reply topic.** Only the access rules of the broker keep others from reading answers or forging them, so the application has to know the topic. MQTT 5 calls the Response Information in CONNACK optional, and the client does not use it.
- **One subscription at QoS 0 for each connection.** Paho for Go does it this way too. MQTTnet subscribes for each request, which costs a round trip each time. QoS 0 lets an answer pass a handler that is running.
- **`respond` takes the client, not a session.** `session()` of a reconnecting client returns one promise for all attempts until one connects, and a message can arrive before that. An answer to a request of a failed attempt would then leave on a later connection, and its payload would stay in memory until one connects. `respond` therefore uses `currentSession()`, which belongs to one attempt.
- **A request does not promise an effect.** `ERR_MQTT_NO_RESPONSE` has a code of its own, because `ERR_MQTT_TIMEOUT` ends the session and this error does not.
- **`allow` and `onReplyError` are required.** The sender of a request chooses where the answer goes, and a refused answer has nobody else who learns of it.

MQTT.js and HiveMQ for Java have no helper for this and leave the matching to the application.

## The caller sets the inbound Receive Maximum, and handlers still run one at a time

Written on 28 December 2026 (UTC), for [#158](https://github.com/dvkam/mqtt/issues/158). The options below were not put to the owner as a question before the work. The default is a proposal that can change until the first release.

Question: how does a client receive more than one QoS 1 or QoS 2 message per round trip?

| Option | Trade-off |
| --- | --- |
| An option that sets the Receive Maximum, with one handler at a time in arrival order (chosen) | The broker keeps the link full, and handlers and acknowledgments keep the order that MQTT-4.6.0-2 and MQTT-4.6.0-3 ask for without further state. A slow handler still limits the rate. |
| The same option, with up to that many handlers at once | A slow handler no longer holds the others back. PUBACK and PUBREC would have to wait for the handlers before them to keep their order, and existing handlers would run beside themselves without having asked for it. A second option can add this later. |
| No option, and a larger fixed value | Nothing to configure. Each client would then reserve memory for a value that fits few of them. |

Question: what is the default?

| Option | Trade-off |
| --- | --- |
| 1, as before (chosen at first, replaced by the update below) | At most two messages wait in memory, and a lost connection repeats at most one QoS 1 message. A client on a slow link has to set the option to get more than one message per round trip. |
| A larger value, such as 16 or 64 | Fast by default. The waiting messages can take that many times `maxPacketBytes`, which matters on a small device. |

Reason given by the pull request author: memory that grows without the caller asking for it is harder to notice than a low rate, and the guide names the option next to the rate.

Consequence: a QoS 2 message no longer waits for the PUBREL of the message before it when the Receive Maximum allows another one. Its handler starts once the PUBREC before it was written.

What follows: running several handlers at once stays open.

Update, 28 December 2026: the owner chose 16 as the default. With 1, a client on a connection with 20 ms of delay received 45 QoS 1 messages per second. MQTT 5 section 3.1.2.11.3 makes the broker assume 65,535 when CONNECT names no value, and MQTT.js 5.18.1 and the HiveMQ MQTT client for Java use 65,535. When CONNECT names no value, Mosquitto 2.0.22 sends a client at most 20 unacknowledged messages by default. It follows an explicit value above that too. EMQX takes the smaller of the client's value and its own limit, which is 32 by default. With fast handlers on a connection with delay, the rate follows the number of messages in flight, so 16 comes close to what a client without a value gets from Mosquitto. A slow handler limits the rate at any value. The default bounds the waiting messages at 16 times `maxPacketBytes`. A value of 1 stays available, and with it a lost connection repeats at most one QoS 1 message.

## A lease on the session state, and a commit that the client waits for

Written on 29 November 2026 (UTC), for [#14](https://github.com/dvkam/mqtt/issues/14). This is the second step of the journal design that the entry "The session journal is a segment of checksummed commit frames" describes. The options below were not put to the owner as a question. The first question was part of the design, whose recommendation the working session took as the plan. The pull request author chose among the others, and the owner has not accepted any of them yet. Status: in the pull request for `feat/session-lease`, not merged when this entry was written. No store that writes to a disk exists yet, and no public option changes.

Question: how does a store that writes to a disk fit a client whose session state steps are synchronous?

| Option | Trade-off |
| --- | --- |
| Synchronous steps that write and sync before they return | No client code changes its order. The event loop of the application stops for every sync, which the design measured at about 5,100 QoS 1 publishes per second on its disk, at any number of publishes in flight. |
| Asynchronous steps that the client awaits | One code path for every store. The state in memory pays a promise and a microtask turn for each publish, which the design measured as 32 percent fewer QoS 1 publishes per second. |
| Synchronous steps on a copy in memory, and one `commit()` that the client waits for where a packet depends on a change (chosen, recommended by the design) | A store writes the changes of one loop turn as one batch. The design measured 2,100 to 2,800 publishes per second with one publish in flight and 28,000 with 32. The state in memory has no `commit` and pays nothing. The client has to wait at each place, and a place that is forgotten breaks the promise of the store without an error. The tests of this pull request fail for each missing wait. |

Reason given by the pull request author: a library must not stop the event loop of its host for a device flush, and this is the only option whose cost for the state in memory is zero.

Question: where do the waits sit?

| Option | Trade-off |
| --- | --- |
| In the functions that write each packet, behind a test for `commit` | One place for each packet. Every publish of every client runs the test, and the functions are on the message path, so the change needs a measurement to show that it costs nothing. An earlier commit of this branch did this for PUBREL, PUBREC and PUBCOMP. |
| In wrappers that only a lease with `commit` gets (chosen) | `open` wraps the transmit function before the first PUBLISH and the release function before PUBREL, and the constructor wraps the packet writer before PUBREC and PUBCOMP. The message path functions in `src/portable.ts`, `src/transportCore.ts` and the other files that `AGENTS.md` lists stay byte identical in the build. The steps `record`, `settle`, `received`, `completed` and `forget` moved into `exchanges()` in `src/sessionState.ts`, and their built code has the same tokens with a deeper indentation. A session with a durable store calls one or two more functions for each packet. |
| In one wrapper around the packet writer, for every packet type | Every message path function stays identical. The client marks a PUBREL as handed over before it calls the writer, so a PUBCOMP that arrived during the wait would end an exchange whose PUBREL had not left. |

Reason given by the pull request author: the proof by identity is stronger than a measurement. The wrapper of the release function waits before `answerPubrec` runs, so it waits before the PUBREL is marked as handed over. It also waits for the wait of the PUBREC before, so the PUBRELs keep the order of their PUBRECs when a store fulfills one wait and returns undefined for a later one. A review found that the wrapper of the transmit function lacked that chain, so the PUBLISH packets could leave out of record order (MQTT-4.6.0-1). It now has the same chain. A second review found the same gap for PUBREC: a PUBLISH that the broker sends again for a delivery of an earlier connection gets its PUBREC without the receive slot, so a later delivery could overtake it (MQTT-4.6.0-3). The packet writer now chains its PUBREC and PUBCOMP waits too, in one chain, so a PUBCOMP also waits for a PUBREC before it. Each wait calls `commit()` in the turn of its change and only then waits for the wait before it, so a change joins the batch that waits, and no commit starts after the session ended.

Question: how does the state keep a connection that ended from changing it?

| Option | Trade-off |
| --- | --- |
| One comparison in each step | Simple to read. Each QoS 1 publish with a session state runs two more comparisons, in `record` and `settle`. |
| Maps of its own for each lease (chosen) | A step through a lease that ended changes maps that nothing reads, so the steps are the code they were. The state copies its maps when a lease is claimed and when it is released, which is work in proportion to the stored publications, twice for each connection. A client object that the application keeps after its connection ended keeps one such copy alive. |

Reason given by the pull request author: the steps run for each message and a claim runs for each connection.

Question: when does a lease stop changing the state?

| Option | Trade-off |
| --- | --- |
| When the session epoch changes, as the design said | A connection that ended could still remove a stored publication of its session, through a late write budget error, while a later connection sends it again. |
| When it is released, and when the state is reset (chosen) | One rule that a journal can also follow: after the release nothing is appended. The epoch stays in the lease for the journal, which writes it into each frame. Two steps are exempt. A handler of an inbound QoS 2 message can settle after its connection ended, so its outcome still counts, guarded by the token of its delivery as before. A SUBACK can settle its `subscribe()` just after the connection ended, so `granted` counts until the epoch changes. |

Reason given by the pull request author: nothing in the client needs the weaker rule, and the stronger one is easier to test.

Question: what happens when a commit rejects?

| Option | Trade-off |
| --- | --- |
| The session ends with the error of the store, and the client writes DISCONNECT with reason 0 (chosen, as the design said) | Nothing the client promised after that point would hold, so it stops. Reason 0 leaves the broker's session to the next connection and discards the Will. |
| The session ends without DISCONNECT | The broker publishes the Will of a client whose connection was healthy. |
| The call that waited rejects and the session goes on | Later packets would leave without their records. |

Reason given by the pull request author: `ERR_MQTT_SESSION_CONFLICT` and `ERR_MQTT_SESSION_MISSING` already end a connection this way when the fault is on the client's side of the session.

Consequences, added by the pull request author:

- `SessionBinding.claim` returns a `SessionLease` or the error. The steps moved from the binding to the lease. `grantedQos`, `drop` and `state` stay on the binding. All of it is internal, as before.
- `registerSessionBinding` and `sessionStateOf` are exported from `src/sessionState.ts` and from no entry point, so that a store in another module can provide a state.
- The public type `ByteClientOptions` loses the member `releaseSession`. It came from an internal options type by accident. No factory read a value that a caller set.
- A publication that waits for its record has its Packet Identifier. When the session ends in that wait, `uncertain` lists it although no byte of it left, because the next connection of the session sends it.
- The stub publication that the state in memory keeps for a QoS 2 publication with its PUBREC stays. The design wanted a record with only the topic. The queue reports each exchange through its publication, so the client would have to build the same stub, and the step that makes it is on the QoS 2 path.
- The design also named `requested`, `subscribed`, `hasSubscriptions` and `observe`. They come with the pull requests that need them.
- After `disconnect()` wrote its DISCONNECT, a commit that rejects writes nothing and closes nothing again, and `disconnect()` rejects with the error of the store. The last changes are not durable, and the session has no other channel for an error after it ended. Resolving would hide a store that lost them. The wait of `disconnect()` for the last commit ends at `timeoutMs` with `ERR_MQTT_TIMEOUT`, as every other wait for a commit does. A review of the pull request led to both, the pull request author chose them, and neither was put to the owner as a question.

What follows: [Session journal](session-store.md) describes the lease and the waits. The file journal implements the lease and has to pass `test/session-store-conformance.ts`.

## Close on a broker session that the session state does not hold, and bind the state to a Client Identifier

Written on 29 November 2026 (UTC), for [#14](https://github.com/dvkam/mqtt/issues/14). This is the first step of the journal design that the entry "The session journal is a segment of checksummed commit frames" describes. The first question below is with the owner and is not decided. The pull request builds its third option, so that the owner can keep the option `adoptBrokerSession` or delete it. The other questions were not put to the owner. The pull request author chose among them, a review of the pull request changed two of the choices, and the owner has not accepted them yet. Status: in the pull request for `feat/session-identity`, not merged when this entry was written.

Question: what does a client do when the broker answers Session Present true and its session state holds no session?

MQTT-3.2.2-4 says: "If the Client does not have Session State and receives Session Present set to 1 it MUST close the Network Connection." Before this change a new state from `createSessionState()` continued such a session, and a test pinned that.

| Option | Trade-off |
| --- | --- |
| Close the connection with a new error (built as the default, not yet decided by the owner) | MQTT-3.2.2-4 is met for a state that never held a session and for a state after a reset, and the journal of #14 gets the same rule. A process that restarts with a new state and `cleanStart: false` no longer picks up the broker's session. That includes a reloaded browser page, which has no journal. It breaks callers that did this. One case stays open, and the consequences name it. A state whose session ended at the broker by its Session Expiry Interval still counts as holding it. |
| Continue the session, as before (not yet decided by the owner) | No break. The clause stays unmet. The state starts empty while the broker's session may hold exchanges of the earlier process. A new QoS 2 publication that takes the Packet Identifier of one of them gets PUBREC and is never delivered (MQTT-4.3.3-10), and nothing reports it. |
| Close by default, and continue when the caller sets `adoptBrokerSession` (built, not yet decided by the owner) | The default is the first option. An application that needs the queued messages after a restart or a page reload sets the option and accepts the risk of the second option for the first connection of a state. One more option to explain, and the clause is not enforced where it is set. |

Reason given by the pull request author for the default: a default that can lose a QoS 2 message without a trace is the worse one to ship, and a caller who needs the session can say so. The option is a boolean in `SessionOptions` and two branches, one in `resume` of `src/sessionState.ts` and one in the option check, so deleting it is a small change.

Question: which session does a state hold?

| Option | Trade-off |
| --- | --- |
| No record, as before | A state that stored the publications of one Client Identifier could be passed to a connection with another one. The broker then continued another session with those publications, or answered Session Present false and the client dropped them while their session lived on. |
| The Client Identifier of the CONNACK that gave the state its session (chosen) | No new parameter. A connection with another `clientId` rejects with `ERR_MQTT_INVALID_ARGUMENT` before the transport opens. MQTT-3.1.3-2 leads to that local error, because it has the identifier name the session state on both sides. The state has no identity before the first CONNACK that it accepts. |
| A `clientId` argument of `createSessionState` | The identity exists from the start. A second place for a value that the factory options already hold, and a breaking change to a call without arguments. |

Reason given by the pull request author: the CONNACK is the moment the state begins to hold a session, so the same moment can name it. A broker name is not compared. The in-memory state has no place where a caller names a broker, and the client cannot derive one behind a custom transport or a load balancer. The journal takes a broker name when it opens and compares it there.

Update, 28 December 2026. The owner chose to [keep session state automatically](../docs/reconnect.md#keep-the-state-for-a-manual-resume) for a positive effective Session Expiry Interval. MQTT-3.1.2-23 requires both peers to keep it. Section 3.2.2.3.2 lets CONNACK change the interval, so even a one-shot client needs the store in its bundle. Sending DISCONNECT with an interval of zero could not cover a network loss after CONNACK.

If the caller supplies no state, the client waits for the accepted CONNACK. This avoids creating a store for an interval of zero and lets the client use the Assigned Client Identifier. The factory exposes the state as soon as the client accepts the session, because a second packet in the same read can end the connection before `connect()` resolves. The reconnecting client with `resume` sends the assigned identifier on its later attempts. An explicit state still needs a nonempty identifier. This revises the earlier decision below.

Question: can a state serve a connection with an empty `clientId`?

| Option | Trade-off |
| --- | --- |
| Refuse it with `ERR_MQTT_INVALID_ARGUMENT` before the transport opens (chosen) | The broker assigns a new identifier to each such connection, so a later connection with the same options could not name the session. The misconfiguration shows at the first `connect()`. A caller can no longer connect with an empty identifier, read the assigned one and pass it with the same state to the next factory, which a broker resumes. A reconnecting client with `resume` and an empty `clientId` now stops at its first attempt. Before, it ran and resumed nothing. |
| Bind the state to the Assigned Client Identifier (the journal design named this for the in-memory state) | The flow with the assigned identifier keeps working. A reconnecting client with `resume` and an empty `clientId` would run until its first reconnect and then stop with an argument error, because its second CONNECT cannot name the session. |
| Bind the state to the Assigned Client Identifier, and let a reconnecting client with `resume` send it on later attempts (found by the review, not taken now) | Both flows work. It needs a `clientId` member on the options type of the reconnecting client and about five lines there, and it relies on the broker accepting the identifier it assigned when a client sends it. |

Reason given by the pull request author: an error at the first connect is easier to act on than one at the first reconnect, and the journal needs a named client in any case. The third option can follow without a break, because it only accepts calls that the first refuses.

Question: where does a caller set the opt-in?

| Option | Trade-off |
| --- | --- |
| In the session options of the factory, beside `cleanStart` and `sessionState` (chosen) | It reaches every factory, and `createReconnectingClient` passes it on with the other factory options, also with `resume`, where the client replaces the state with its own. |
| As an argument of `createSessionState` | The risk would be tied to the object that carries it. A reconnecting client with `resume` creates its own state, so it would need the option a second time. |

Reason given by the pull request author: one option in one place serves both ways to resume.

Question: what does a reconnecting client do after `ERR_MQTT_SESSION_MISSING`?

With `resume` the error can only follow an attempt that sent the `cleanStart: false` of the factory options before a session connected. Every other attempt sends Clean Start true, or continues a session that the state holds.

| Option | Trade-off |
| --- | --- |
| Send Clean Start true on the next attempt (the first version of this pull request) | The client keeps a connection without help. The broker discards the session and every message it queued, although the application had asked to continue that session. A restarted consumer loses its backlog without a decision by anyone. |
| Stop with reason `fatal` (chosen after a review, the owner has not decided between this and the option above) | The client never discards a broker session that the application did not ask it to discard. The error message names the two ways on, `adoptBrokerSession` and Clean Start true. A client with `cleanStart: false` and without `adoptBrokerSession` also stops when the CONNACK of its first CONNECT was lost, because the broker started a session that the state never saw. |
| Continue the broker's session without being asked | That is the lenient option of the first question for every reconnecting client. |

Reason given by the pull request author: the review showed that the first version replaced a session in exactly the case in which the application had asked to keep it. Without `resume` the client stops too, because every attempt would send the same CONNECT. The client has no code of its own for this. `ERR_MQTT_SESSION_MISSING` stops it as any error does that is not listed for a retry, also when a handler lets such an error of another client escape from a connected session.

Question: how does the connection end?

| Option | Trade-off |
| --- | --- |
| DISCONNECT with reason 0, then close, and a new code `ERR_MQTT_SESSION_MISSING` (chosen) | The broker discards the Will and keeps its session for the Session Expiry Interval in effect, so the caller can still adopt the session or replace it. The broker did nothing wrong, so no error reason code fits. A code of its own lets a caller tell this end from every other. |
| Close without DISCONNECT | The clause asks only for the close. The broker would publish the Will of a client that never took part in the session. |
| `ERR_MQTT_SESSION_CONFLICT` | That code means that the state holds the session and a stored publication no longer fits. A retry can heal it. This end never heals by a retry with the same options. |

Reason given by the pull request author: `ERR_MQTT_SESSION_CONFLICT` already ends a resume with DISCONNECT 0 for the same reason, and the two cases need different reactions.

Question: what about a CONNECT with Clean Start false and no Session Expiry Interval, from a state that holds no session?

MQTT 5 section 3.1.2.11.2 says that an absent interval counts as 0 and that the session then ends when the connection closes. The interval of a CONNECT applies to the session from then on, whatever an earlier CONNECT had set. The review reproduced the effect on Mosquitto, where a session with an interval of 300 and its queued messages were gone after one failing attempt without an interval.

| Option | Trade-off |
| --- | --- |
| Send it | When the broker keeps a session, the client refuses to continue it and the broker discards it at the close. The refusal protects nothing. When the broker keeps none, the result is that of Clean Start true. |
| Reject it with `ERR_MQTT_INVALID_ARGUMENT` before the transport opens, unless `adoptBrokerSession` is set (chosen after the review) | A CONNECT that can only end a session it refuses, or do what Clean Start true does, is not sent. The check reads the interval of the options. A broker can set another interval in its CONNACK (section 3.2.2.3.2), and the check cannot see that. It breaks a caller that passed `cleanStart: false` and a new state without an interval. With `adoptBrokerSession` the caller continues the session and may end it with the connection. |

Reason given by the pull request author: the strict rule exists so that a session survives the attempt that refused it, and this CONNECT is the one form in which it would not.

Consequences, added by the pull request author:

- A state holds a session from the first CONNACK that a connection with it accepts, also when it stores no exchange. That is a CONNACK with Session Present false, or one with Session Present true under `adoptBrokerSession`. `resetSession()` of a reconnecting client ends that, and the next attempt sends Clean Start true as before.
- The state keeps no clock and does not read the Session Expiry Interval. A session that ended at the broker by its interval, which is at the close of the connection for an interval of 0, still counts as held. A broker then answers Session Present false, and the client drops what it stored. When another program opened a session under the Client Identifier in between, the broker answers Session Present true, and the client continues that session with what it stored. The review proposed to end the hold at the close of a connection with an interval of 0. That was not built. The stored publications of such a state are reported as `dropped` at the next CONNACK with Session Present false, and a rule that ended the hold earlier would need a second way to report them and a rule for adopting a session over them. The limit is in the guide.
- The client checks the session state before accepting the CONNACK. If the state rejects the session with `ERR_MQTT_SESSION_MISSING` or `ERR_MQTT_SESSION_CONFLICT`, no publication from it reaches a handler, even in the same read as the CONNACK.
- `SessionBinding.claim` takes the Client Identifier and returns the error that `connect()` rejects with. `SessionBinding.resume` takes the opt-in, and `SessionBinding.holdsSession` is new. All are internal.
- The knowledge of a reconnecting client about its `subscriptions` stays in the client, as the entry "Subscribe on a resumed session unless the client knows that the session holds the subscriptions" decided. On an adopted session the client subscribes, because it has seen no SUBACK of that session.
- `test/packed/qos2.mjs` and four tests connected a new state to a session of an earlier client. They now set `adoptBrokerSession`.

What follows: [Reconnecting](../docs/reconnect.md#a-session-that-the-state-does-not-hold) is the guide, and [error codes](../docs/errors.md) lists the code. The model `SessionHeld` in `verification/` covers the rule. The journal of #14 stores the Client Identifier, the broker name and whether a CONNACK gave it a session, and applies the same rule after a restart.

Update, 29 December 2026: the entry "Only a client that has the session state continues a session" removes `adoptBrokerSession`.

## End the session on a PUBLISH the client cannot acknowledge, and hold the PUBREC of a duplicate

Written on 28 November 2026 (UTC), for [#148](https://github.com/dvkam/mqtt/issues/148) and for the open case of the entry "QoS 2 in both directions". Two reviews of the QoS 2 pull request found that a client without the handler for a QoS dropped a PUBLISH of that QoS without an acknowledgment, and that a resumed session could lose a QoS 2 message. The owner asked in a working session for both to be fixed and named the target behavior: a protocol error with a DISCONNECT for a PUBLISH above the handlers, the same end for every packet before CONNACK, and a PUBREC that waits for a handler of an earlier connection. The request named reason code 0x82 for that DISCONNECT and asked for it to be checked against the specification. A review then found the sentence of section 3.3.4 that names 0x9B, and the owner has been told of the change to 0x9B and has not explicitly accepted it. The rule that `onQosTwoMessage` needs `onQosOneMessage` was proposed to the owner in that session, and the owner did not object. The owner has not explicitly accepted it. The other options below were not put to the owner as a question. The pull request author chose among them, and the owner has not accepted them yet. Two reviews of that pull request on 29 November 2026 changed the reason code, the treatment of a handler option that is no function and the statement about the DUP flag, and this entry has their result. Status: in the pull request for `fix/inbound-acknowledgements`, not merged when this entry was written.

Question: what does a client do with a QoS 1 or QoS 2 PUBLISH that it has no handler for?

| Option | Trade-off |
| --- | --- |
| End the session with `ERR_MQTT_PROTOCOL` and a DISCONNECT (chosen) | The application learns at once that messages arrive which it cannot take, and the broker is told why the connection ends. A session that used to stall without an error now ends. The PUBLISH gets no acknowledgment, so MQTT-4.5.0-2 is not met by its letter, and section 3.3.4 prescribes the DISCONNECT for this case. |
| Acknowledge the PUBLISH and discard the message | MQTT-4.5.0-2 allows an acknowledgment "regardless of whether it elects to process the Application Message". The session would go on, and every such message would be lost without a trace, at a QoS that promises delivery. |
| Drop the PUBLISH without an acknowledgment, as before | The broker's send quota fills, delivery of every QoS 1 and QoS 2 message stops, and nothing reports it. It breaks MQTT-4.5.0-2. |

Reason given by the pull request author: a QoS 1 or QoS 2 message that no code receives must not look delivered, and a stalled session is worse than an ended one.

Question: which reason code does that DISCONNECT carry?

| Option | Trade-off |
| --- | --- |
| 0x9B, QoS not supported (chosen after a review, the owner has been told and has not explicitly accepted it) | MQTT 5 section 3.3.4 addresses this case: "If a Client receives an unsolicited Application Message (not resulting from a subscription) which has a QoS greater than Maximum QoS, it uses a DISCONNECT packet with Reason Code 0x9B (QoS not supported) as described in section 4.13 Handling errors." A conforming broker reaches this code through a subscription that it assigned or that another program left in the session, which is no protocol error of the broker. The reason code table of section 3.14.2.1 lists 0x9B with the sender "Server" and the description "The Client specified a QoS greater than the QoS specified in a Maximum QoS in the CONNACK", so the specification disagrees with itself, and a broker that follows the table may log an unexpected code. |
| 0x82, Protocol Error (the code the request named, and the first version of this change) | The table lets a client send it. It blames the broker for a PUBLISH that a conforming broker can send. |
| 0x83, Implementation specific error | The table lets a client send it, and it says the packet is valid. No sentence of the specification names it for this case. |

Reason given by the pull request author: the sentence of section 3.3.4 is the only one that addresses a client that gets a QoS it does not support, and the table row describes the other direction. The error keeps the code `ERR_MQTT_PROTOCOL` and the class `ProtocolInputError`, and its `reasonCode` is 0x9B. 0x82 stays for the packets that a conforming broker cannot send, such as a PUBREL before the client's PUBREC.

Question: may a client set `onQosTwoMessage` without `onQosOneMessage`?

| Option | Trade-off |
| --- | --- |
| No. `connect()` rejects with `ERR_MQTT_INVALID_ARGUMENT` before the transport opens (chosen, proposed to the owner and not objected to) | The handlers then give one number, the highest QoS the client acknowledges, and `subscribe` already required both handlers for `qos: 2`. A caller that set only `onQosTwoMessage` must add a handler. |
| Yes, and a QoS 1 PUBLISH ends the session | It keeps existing callers working until a publisher uses QoS 1 on a topic they subscribed to at QoS 2. That is a failure in production that the options could have shown at start. |

Question: how does a resumed session learn that its subscriptions need a handler the new client lacks?

| Option | Trade-off |
| --- | --- |
| The session state records the highest QoS that a SUBACK granted, and `connect()` with Clean Start false rejects with `ERR_MQTT_INVALID_ARGUMENT` before the transport opens (chosen) | One number in the state and one comparison per connection. The mistake shows before any packet, as the other session options do. The record does not fall when a subscription ends, so a client that unsubscribed from its only QoS 2 filter still needs both handlers to resume. |
| Reject after CONNACK with `ERR_MQTT_SESSION_CONFLICT` | It rejects only when the broker really resumed the session. That code tells a reconnecting client to retry, and a retry cannot add a handler, so the client would keep retrying the same error. |
| Record each filter with its granted QoS | Exact for the subscriptions the state has seen, and it falls after an unsubscribe. It costs memory per subscription and still misses the subscriptions below. |
| Also record the requested QoS before the SUBSCRIBE is written (not implemented) | It closes the case of a SUBACK that never arrived, because the broker may hold a subscription that the state has not seen granted. It rejects a later connection also when the broker granted less than the request, and the record cannot fall once the SUBACK is lost. |
| No record. The first PUBLISH above the handlers ends the session | Nothing to store. The mistake in the client's options then shows only when a message arrives. |

Reason given by the pull request author: the chosen record is the smallest one that turns the common mistake into an argument error. No record in the client is complete. The state does not know a subscription of another process under the same Client Identifier, of an earlier process whose state is gone, one whose SUBACK never arrived, or one the broker assigned. For those the first PUBLISH above the handlers still ends the session with DISCONNECT 0x9B, and [Error codes](../docs/qos1-receive.md#a-message-without-a-handler) lists the case. `drop()` of the session state resets the record, as the start of a new session does.

Question: what does a resumed session do with the duplicate of a QoS 2 PUBLISH whose handler an earlier connection started and that still runs?

| Option | Trade-off |
| --- | --- |
| Hold the PUBREC until that handler settles, in the one receive slot (chosen, as the owner asked) | The broker cannot finish the exchange before the handler fulfilled, so a handler that fails gets the message again, and no second message arrives beside a running handler. A handler that never settles ends each connection that waits for it at the operation deadline. |
| Send PUBREC at once, as before | The session moves on while the old handler runs. A handler that fails afterwards loses the message, and nothing reports it. In a fuzz run of the review, every lost message came through this path. |
| Call the handler again at once | No wait, and two calls for one delivery run at the same time. |

Question: is a QoS 2 PUBLISH without DUP a duplicate when an earlier connection stored its Packet Identifier?

This question came from a reproduction on `main`. A broker loses its session, the CONNACK with Session Present false is lost with its connection, and the next CONNACK says Session Present true for the broker's new session. A new message under a stored identifier then got PUBREC and never reached the handler.

| Option | Trade-off |
| --- | --- |
| No. It is a new message, and its delivery replaces the record (chosen) | A new message of the replaced session reaches the handler when its first copy arrives. When that first copy is lost with its connection, the broker sends the message again with DUP, as MQTT-3.3.1-1 requires, and the client still takes it for the stored one. That part of the loss stays, as a known limit. A broker that breaks MQTT-3.3.1-1 and sends a PUBLISH again without DUP on a resumed session gets its message delivered twice. MQTT-4.3.3-10 does not name the DUP flag, so the client relies on the sender's clause where the receiver's clause is silent. |
| Yes, as before | The client never delivers twice, whatever the broker does. With a conforming broker it loses a message without an error in the case above. |
| Drop the stored identifiers after a connection attempt that wrote CONNECT and read no CONNACK | It needs no DUP flag. Most such attempts fail for a network reason while the broker keeps its session. The broker then sends its PUBLISH again with DUP, and the client, which dropped the identifier, delivers the message a second time with a conforming broker. Another branch uses this rule for subscriptions, where making a subscription again does no harm. A second delivery does. |
| End the session with a protocol error | It reports the mismatch. The broker did nothing wrong in the case above, and after the reconnect it sends the message again with DUP under the stored identifier, which loses it as before. |

Reason given by the pull request author: section 3.3.1.1 defines DUP 0 as the first attempt to send the packet, and MQTT-2.2.1-4 and MQTT-4.4.0-1 leave a conforming sender no way to send DUP 0 under an identifier that the receiver recorded on an earlier connection of the same session. The rule applies only to identifiers of earlier connections, because a session cannot change within a connection. The rule closes the loss for a first copy that arrives and not for one that is lost, because the specification gives a receiver nothing to tell a new message with DUP from the stored one: "The receiver of an MQTT Control Packet that contains the DUP flag set to 1 cannot assume that it has seen an earlier copy of this packet." [QoS 2](../docs/qos2.md#a-publish-without-dup-for-a-stored-identifier) quotes the clauses and states the known limit with its three conditions.

Consequences, added by the pull request author:

- A handler option that is neither undefined nor a function, such as `null`, rejects at `connect()` with `ERR_MQTT_INVALID_ARGUMENT`. Before, the client took `null` for a handler and acknowledged a PUBLISH that no code received. The declared types already refused such a value.
- A session that stalled now ends. A client without `onQosOneMessage` that received a QoS 1 PUBLISH kept running and got no further QoS 1 or QoS 2 message. It now ends with `ERR_MQTT_PROTOCOL`, and a reconnecting client stops with the reason `fatal`.
- A packet other than CONNACK before CONNACK ends the attempt for every QoS and handler set. Before, a QoS 0 PUBLISH, an acknowledgment or a PINGRESP before CONNACK was ignored and `connect()` succeeded. The error of a QoS 1 or QoS 2 PUBLISH before CONNACK is now a `ProtocolInputError` with reason 0x82. Its message changed to `MQTT PUBLISH arrived before CONNACK`.
- Update, 29 December 2026. Section 3.1.4 permits a DISCONNECT after CONNECT and section 4.13.1 recommends it for protocol errors. The peer may not speak MQTT. The client submits the notice but closes without waiting for the write, so `connect()` rejects promptly.
- A DISCONNECT before CONNACK keeps its own outcome, `ERR_MQTT_BROKER_DISCONNECT` with the broker's reason code, although MQTT-3.2.0-1 forbids the packet. The reason code tells a reconnecting client whether to retry.
- A PUBREL for a publication whose handler still runs is a protocol error with reason 0x82 on every connection of the session. Before, that held only for a handler of the current connection, and the PUBREL for a handler of an earlier connection got PUBCOMP.
- The duplicate that waits takes the receive slot of its connection. A broker that sends a second QoS 1 or QoS 2 PUBLISH beside it gets DISCONNECT 0x93. Before, identifiers of earlier connections never held the slot.
- The packet listener of a transport no longer filters by handler. It forwards a PUBLISH of every QoS, and the session decides.
- The QoS 2 guide said that a duplicate is recognized "with or without the DUP flag". That now holds only on the connection that received the first PUBLISH.

What follows: [Inbound QoS 1](../docs/qos1-receive.md#a-message-without-a-handler) states the rule for a PUBLISH above the handlers, and [QoS 2](../docs/qos2.md#handler-failures) the held PUBREC. A journal for #14 has to store the granted QoS with the session.

Update, 29 November 2026: a new state no longer continues the session of an earlier process unless the caller sets `adoptBrokerSession`. Only then can a subscription of that process deliver above the handlers.

Update, 28 December 2026: the owner chose that `adoptBrokerSession` needs `onQosOneMessage` and `onQosTwoMessage`, and that the QoS of a SUBSCRIBE counts before its SUBACK arrives. The owner asked how to follow MQTT-4.5.0-2 without losing a message that no handler takes. A PUBACK or PUBREC with an error code ends the delivery (MQTT-4.4.0-2), so the client can only make sure that the handlers exist before the broker delivers. The state counts the SUBSCRIBE packets without a SUBACK. A connection is therefore not rejected when the broker granted less than the request, which was the drawback of the option in the table above. MQTT.js 5.18.1 takes no such step. It acknowledges a message with success when no listener exists.

Update, 28 December 2026: the entry "Refuse a message that no handler takes" replaces the first two choices of this entry.

## Refuse a message that no handler takes

Decided on 28 December 2026 (UTC). The owner asked for a profile without a partial rule, and to look at the specification and at other clients for a way that has no disadvantage. The owner then accepted the recommended option.

Question: what does a client do with a QoS 1 or QoS 2 message that no handler takes?

| Option | Trade-off |
| --- | --- |
| Refuse it with 0x83 in PUBACK or PUBREC, and offer the handler `onUnhandledMessage` that receives every such message (chosen, recommended) | It meets MQTT-3.3.4-1 and MQTT-4.5.0-2, and the session goes on. An application that must not lose such a message sets one handler. Without it the message is lost for this client, because the broker must not send it again (MQTT-4.4.0-2). The acknowledgment and a diagnostic event both say so. |
| End the session with DISCONNECT 0x9B, as before | The message stays at the broker until the session ends. A client that lacks the handler meets it again on each connection, so a reconnecting client stops for good. It does not meet MQTT-4.5.0-2. |
| Acknowledge it with success | MQTT.js 5.18.1, Opifex, Paho, MQTTnet, rumqttc and the HiveMQ client for Java do this by default. Nothing tells the broker or the application that the message was not processed. |

Reason given: an acknowledgment is mandatory, and one with an error code is the only acknowledgment that does not claim a delivery. The HiveMQ client for Java offers a stream of all messages, or of those that no other stream takes, which is the model for `onUnhandledMessage`.

Consequences, added by the pull request author:

- Update, 29 December 2026. Section 3.3.4 limits DISCONNECT 0x9B to unsolicited messages above the Maximum QoS in CONNACK. The client checks the highest granted or still pending subscription QoS before rejecting such a message. The session keeps that upper bound across resumes and unsubscribes. This avoids tracking each filter, but can let an unsolicited message through.
- A client without a handler for QoS 1 now sends its Receive Maximum too, because it takes part in these exchanges.
- A PUBACK with a reason code takes 5 bytes. A client without a handler for every QoS up to the broker's Maximum QoS declines a Maximum Packet Size of 4.
- A refusal removes the stored record of an earlier QoS 2 message with the same Packet Identifier before its PUBREC leaves (MQTT-4.3.3-9).
- The diagnostic event names the QoS and not the topic, because diagnostics carry no packet contents.
- Mosquitto 2.0.22 and 2.1.0 do not free the place in the Receive Maximum after a refusing PUBREC, against section 4.9. A test found that after the owner had chosen. After 16 refused QoS 2 messages Mosquitto delivers no further QoS 1 or QoS 2 message on that connection. [Inbound QoS 1](../docs/qos1-receive.md#a-message-without-a-handler) states the limit.

Update, later on 28 December 2026: the entry "Accept and drop a QoS 2 message that no handler takes" replaces this choice for QoS 2.

## Accept and drop a QoS 2 message that no handler takes

Decided on 28 December 2026 (UTC). The owner chose the recommended option after the Mosquitto bug below was found.

Question: what does a client do with a QoS 2 message that no handler takes, when a refusal can stop the delivery of other messages?

| Option | Trade-off |
| --- | --- |
| Accept it, drop it and report a `dropped` event, and keep the refusal at QoS 1 (chosen, recommended) | Delivery goes on with every broker. The broker takes the message for delivered, and only the diagnostic event says that it was not processed. |
| Refuse it with 0x83 in PUBREC, as before | The acknowledgment is honest, and the message is lost all the same (MQTT-4.4.0-2). Mosquitto up to version 2.1.4 does not free the place in the Receive Maximum after such a PUBREC ([issue 3879](https://github.com/eclipse-mosquitto/mosquitto/issues/3879)). After 16 refusals it delivers no further QoS 1 or QoS 2 message on that connection. |

Reason given: the loss of one message that nobody asked for is smaller than the silent stop of all messages. MQTT.js 5.18.1, Paho and the HiveMQ client for Java accept such a message too.

Consequences, added by the pull request author:

- The client never sends a PUBREC with an error code, so MQTT-4.3.3-9 is out of profile again.
- The `refused` event carries QoS 1 only, and the new `dropped` event QoS 2.
- A client with a handler for QoS 1 accepts a Maximum Packet Size of 4 again, because only a refusing PUBACK takes 5 bytes.

## One `onMessage` handler for every QoS

Decided on 28 December 2026 (UTC). The owner chose the recommended option as one of four changes to make before the API is frozen.

Question: how many message handlers do the client options have? There were four: `onMessage` for QoS 0, `onQosOneMessage`, `onQosTwoMessage` and `onUnhandledMessage` for what the other three left out.

| Option | Trade-off |
| --- | --- |
| One `onMessage` that receives every QoS (chosen, recommended) | One option to learn, and it is the same type as the handler of a subscription. A client with it can never refuse or drop a message by mistake. A handler can read `messageId` at any QoS, and it is `undefined` at QoS 0. |
| Keep the four handlers | Each handler has one literal `qos` in its type. The application has to know which handlers a QoS 2 subscription needs, and a message can still arrive at a QoS without one. |

Reason given: the QoS is a promise between the client and the broker, and most applications process a message in the same way at each level. MQTT.js has one `message` event, Paho has one `messageArrived` callback, and the HiveMQ client for Java has one stream for all messages. None of them has a handler for each QoS.

Consequences, added by the pull request author:

- A subscription at QoS 1 or QoS 2 needs `onMessage` in the client options. This stays true for a subscription with its own handler, because the broker can send a message before SUBACK and after UNSUBSCRIBE (MQTT 5 sections 3.8.4 and 3.10.4). Update, 29 December 2026: a handler of its own is enough now, see [the entry about subscriptions with a handler of their own](#a-subscription-needs-only-its-own-handler).
- The client awaits the handler before the acknowledgment at QoS 1 and QoS 2, and it does not wait at QoS 0, as before. At QoS 0 the broker expects no answer, and the client has no way to slow the broker down.
- `SubscriptionHandler` and `SubscriptionMessage` are now `MessageHandler` and `ReceivedMessage`. `NodeMessage` and `BrowserMessage` name a received message of any QoS. The four types for one QoS on one platform are gone.
- `MessageHandler` is a union of two function types, one that returns `void` and one that returns a promise. TypeScript then accepts `message => list.push(message)`, which the return type `void | Promise<void>` would refuse.

## A subscription needs only its own handler

Decided on 29 December 2026 (UTC). The owner asked for the change after a developer who built a gateway from the documentation alone found the old rule surprising.

Question: may a QoS 1 or QoS 2 subscription that has its own handler do without `onMessage` in the client options?

| Option | Trade-off |
| --- | --- |
| Yes, and the client reports what still finds no handler (chosen, recommended) | An application writes only the handlers that it needs. The client loses a message that the broker sends after UNSUBACK, or for a filter that a restarted process did not name, unless it has `onMessage`. |
| No, as before | No message can miss a handler. Every application writes a second handler that almost never runs, and has to decide what it does. |
| End the connection when a message finds no handler | The loss cannot go unnoticed. One late message would stop a gateway for a reason that its author cannot prevent. |

Reason given: MQTT.js delivers every message to one event and leaves the choice to the application. Paho and the HiveMQ client for Java accept a handler for one subscription and need no other one. MQTT 5 lets the broker send a message before SUBACK and after UNSUBSCRIBE (sections 3.8.4 and 3.10.4), and the client can cover all of these cases except a message after UNSUBACK.

Consequences, added by the pull request author:

- A message goes to the handlers that its subscriptions had when it arrived, also when it waited while one of them ended.
- A filter keeps its Subscription Identifier when it gets another handler, and the handler of a new filter stays when the connection ends before the SUBACK.
- A session file takes the handlers of the earlier process in `openSessionFile()`, because the broker can deliver before any `subscribe()` call. The option is not part of the client factories, because a session in memory already has its handlers.
- A connection that can resume a session needs `onMessage` only if a QoS 1 or QoS 2 subscription without a handler of its own exists. After a restart the client cannot check that every filter is named, because the file does not record them.
- The identifier of a filter in a file is a hash of 28 bits. The alternative was a record of the numbers in the file, which needs a commit before each SUBSCRIBE at QoS 0 too. Two filters with the same hash that both match a topic can get a message twice.
- The `dropped` event also reports QoS 0.

## The session journal is a segment of checksummed commit frames

Written on 28 November 2026 (UTC), for [#14](https://github.com/dvkam/mqtt/issues/14). A design for the session journal was written in a working session, with options and a recommendation for each choice, and the pull requests for #14 follow it. The options below were not put to the owner as a question. The pull request author chose among them, and the owner has not accepted them yet. Status: in the pull request for `feat/journal-format`, not merged when this entry was written. That pull request adds the format and its recovery rules as functions over bytes. Nothing reads or writes a file yet, and no entry point exports the module.

Question: what does the journal keep on disk, and how does it change with each publish?

| Option | Trade-off |
| --- | --- |
| One file per session, rewritten atomically: write a temporary file, sync, rename, sync the directory | The whole state and two syncs for each change, which is too slow for a publish. |
| A snapshot file and a separate log file | One sync per batch, and two files that must agree. |
| An append-only segment whose first frame is a snapshot (chosen, recommended by the design) | One write and one sync per batch, and one file is the truth at any time. Compaction writes the next segment. The format and its recovery are code this repository owns and tests. |
| A database file through `node:sqlite` | Atomic commits and kernel locks without new code. The module is at stability 1.2, release candidate, in the Node 26 documentation, it has only a synchronous API, so each commit stops the event loop, and a test cannot stop it between a write and a sync. |

Reason given by the pull request author: a publish must cost one sync that it can share with other publishes, and the kill-point tests of #14 need a storage they can stop at every step.

Question: how is a publication stored?

| Option | Trade-off |
| --- | --- |
| As the MQTT 5 PUBLISH packet the client's encoder writes (chosen, recommended by the design) | No second encoding of topic, payload and properties. Recovery uses the client's decoder and returns the publication value that the in-memory state holds, so the session resume code applies one rule for a smaller Maximum Packet Size to both. |
| In a layout of its own | Independent of the wire codec. A second encoder and decoder for every PUBLISH property, with their own tests. |

Reason given by the pull request author: the codec already encodes every property the client accepts, and its tests already pin those bytes.

Question: how does recovery check a stored PUBLISH?

| Option | Trade-off |
| --- | --- |
| The stored bytes must equal the bytes the encoder writes for the decoded publication | The strictest check, and the first version of the pull request had it. It ties format version 1 to the byte output of today's encoder. A later encoder that writes the properties in another order would make every older journal unreadable, with nothing in the journal tests to say so. |
| Decode, then check the fields and the frame of the packet (chosen) | The packet must decode, have QoS 1 or 2, no DUP, no Topic Alias and no Subscription Identifier, and the encoder must accept the decoded publication and give it the same first byte, Remaining Length and length. The order of the properties is free, so the format version does not move with the encoder. A segment in hex with every property is in the tests, and a change that stops reading it fails there. |

Reason given by the pull request author: a review of the pull request named the coupling, and a journal must stay readable across a release that only reorders bytes the decoder already accepts in any order.

Question: how does a reader tell the frames of a segment from other bytes that look like frames?

| Option | Trade-off |
| --- | --- |
| By the checks of the frame alone | A publication payload is stored inside a frame, and whoever supplies payloads can write a valid frame into one. A torn tail with such a payload then reads as damage, and a healthy journal cannot be opened. |
| By the generation of the segment in every frame | The first version of the pull request had it, against blocks of a deleted segment in a torn tail. The generation is a small counter from the file name, so a payload can carry frames for a range of generations, and two journals on one file system both have a generation 1. |
| By eight random bytes for each segment, in the prefix and in every frame (chosen, recommended by the review) | A payload author cannot know them, and no two segments share them. A reader compares them before it computes a CRC-32, so frame-shaped bytes cost one comparison where they cost a pass over the rest of the file before. A damaged prefix leaves them unknown. Only the first frame, where a writer puts no payload, then vouches for itself. |
| The random bytes also in the file name | Catches a whole deleted segment that a file system leaves at the start of a new file. The writer lock of the design creates the file of the next generation by a name every opener can compute, which a random part in the name breaks. Not needed, because [the storage rules](https://github.com/dvkam/mqtt/blob/804cf04/docs/journal.md#what-a-storage-layer-must-do) never use a generation number twice, so such a segment names another generation and reads as incomplete. |

Reason given by the pull request author: the review reproduced the denial with a planted frame in 5,072 of 5,256 cuts, and one mechanism answers it, the stale blocks of a same-numbered segment and the quadratic search.

Consequences, added by the pull request author:

- A frame is one commit batch and has one CRC-32, from `crc32` of `node:zlib`. A frame that fails its checks at the end of a segment is a torn tail, which recovery drops. A frame that fails them before a valid frame makes the segment unreadable, because a writer writes a frame only after it synced the one before.
- The generation is in the `segment` record of the snapshot. A segment that names another generation than its file name is incomplete, as a segment without a snapshot is.
- Recovery is strict. An unknown format version, an unknown record type, a record that does not apply to the state before it, and a frame of the wrong epoch each make the segment unreadable with a reason. No rule skips what it does not understand. The module exports the code that applies records as a mirror, which also runs the value checks of the frame encoder, so a writer refuses a record before it writes it whenever the encoder or recovery would refuse it. The mirror keeps its own copy of a publication's payload and Correlation Data, as the in-memory session state does.
- `encodeFrame` throws a RangeError and no other error for a value the format cannot hold. The error of the PUBLISH encoder is its cause.
- A recovered publication holds copies of its payload and Correlation Data. A view would keep the whole segment in memory for as long as one small publication is stored.
- A stored PUBLISH that is marked as text must hold UTF-8, on the way in and at recovery, as `capturePublication` requires. The check is `isUtf8` of `node:buffer`, which builds no string.
- Damage inside the last frame of a segment looks like a torn tail, and recovery drops that frame. A second sync for every commit would tell the two apart.
- The module imports `node:zlib`, so it is for Node. `durable-mqtt`, `durable-mqtt/browser` and `durable-mqtt/portable` do not import it, and the browser bundles do not change.

What follows: [Session journal](https://github.com/dvkam/mqtt/blob/804cf04/docs/journal.md) describes the format. The storage that reads and writes the segments, the lock, the entry point and the client changes are later pull requests for #14. The durability level, the session expiry rule, the error codes, the entry point name, the fields of a recovered publication, the inbound Receive Maximum and the takeover option are choices of those pull requests, and each records its own entry.

Update, 29 December 2026: the [session file](../docs/session-file.md) keeps the state in SQLite, and the segment format is removed. No release wrote it.

## Subscribe on a resumed session unless the client knows that the session holds the subscriptions

Written on 28 November 2026 (UTC), for the reconnect work of [#12](https://github.com/dvkam/mqtt/issues/12). The defect has no issue of its own. A probe over a scripted transport showed that a reconnecting client with `resume` and `subscriptions` could be connected without its subscriptions. When a connection ended before its SUBACK arrived and the broker then answered Session Present true, the client sent no SUBSCRIBE and no event reported it. The options below were not put to the owner as a question. The pull request author chose among them, and a review changed two of the choices, as the entry says. The owner has not accepted them yet. Status: in [#207](https://github.com/dvkam/mqtt/pull/207), not merged when this entry was written.

Question: where does the client keep what it knows about the subscriptions of the session?

| Option | Trade-off |
| --- | --- |
| One boolean in `createReconnectingClient` (chosen) | The value describes the `subscriptions` of one reconnecting client, and that client reads every CONNACK of its own attempts. With `resume` the client builds the session state itself, so both live equally long. `src/sessionState.ts` does not change. A CONNACK that another factory receives with the same `sessionState` stays unseen, so the guide says that such a state must serve no other factory while the reconnecting client runs. |
| A value in the session state of `src/sessionState.ts` | It would be cleared with the stored publications when any connection of the state reads Session Present false. Two reconnecting clients with different `subscriptions` can use one state in turn, so the value would have to name the filters, and every factory would carry code that only the reconnecting client reads. |
| Derive it from the earlier `connected` events | No new state, but a journal for #14 would have to replay events to restore it, and an attempt that failed between two events leaves no event to derive from. |

Reason given by the pull request author: the supervisor is the only reader and the only writer, and one explicit value is what a journal can store with the session.

Question: which failures end that knowledge?

| Option | Trade-off |
| --- | --- |
| Every attempt starts without the knowledge and gets it back from a CONNACK with Session Present true or from a refused CONNACK (chosen) | A CONNECT that reaches a broker which lost the session starts a new, empty session. When the client never reads that CONNACK, the next attempt reads Session Present true for the empty session, so the client must not trust it. A refused CONNACK is different. Section 3.1.4 of MQTT 5 has the broker process Clean Start only for a CONNECT that it accepted, and MQTT-3.2.2-6 sets Session Present to 0 in a CONNACK with a reason code other than 0, so the session is as it was. The client cannot tell a lost CONNACK from a connection that never opened, so it subscribes again after both. The cost is one SUBSCRIBE for each subscription, and the matching retained messages again, on the resume after such an attempt. |
| Only a CONNACK with Session Present false that the client read ends it | No repeated SUBSCRIBE after an outage. The lost CONNACK above then leaves the client connected without subscriptions, which is the defect again. A model broker that drives the client finds the sequence within three connections. |
| Also keep the knowledge when the transport reports that it never opened | It would spare the repeated SUBSCRIBE after a refused TCP connection. `connect()` rejects with the transport's own error, and the supervisor has no field that says whether CONNECT was written. It would need a new signal from the core. |

Reason given by the pull request author: a repeated SUBSCRIBE is legal and replaces the subscription (MQTT-3.8.4-3), while a missing one loses messages without an error. The first version of the pull request also ended the knowledge after a refused CONNACK. The review showed from section 3.1.4 that this was not needed.

Question: which outcomes of a subscription let the client stop repeating it on a resume?

| Option | Trade-off |
| --- | --- |
| A SUBACK, a refused SUBACK and `ERR_MQTT_INVALID_ARGUMENT` (chosen) | The broker has answered, or the client rejects the subscription from its own options and would do so on every connection. A subscription that can never succeed then does not make every resume repeat the others. `ERR_MQTT_CAPACITY` does not count, because the Maximum Packet Size of the next connection can let the SUBSCRIBE through. |
| Only a SUBACK, granted or refused | The rule is one sentence. A QoS 1 subscription without `onQosOneMessage` then keeps the client from ever knowing, so every resume makes all the other subscriptions again and their retained messages arrive again. The first version of the pull request did this, and the review found it. |
| Track each subscription on its own | Only the missing subscriptions would be repeated. The event's `subscriptions` would then list some entries and not others, which breaks its documented shape of one outcome for each entry. |

Reason given by the pull request author: all or nothing keeps the event's shape, and the two settled errors are the ones no later connection changes.

Consequences, added by the pull request author:

- `resumed: true` no longer means that the `connected` event has no subscription outcome to check. The event lists outcomes, and among them a refused SUBACK, whenever the client subscribed. Code that read an empty `subscriptions` as another word for `resumed` is wrong now.
- The client records the knowledge with the `connected` event and not with the last SUBACK. A session that ends between the two reported no outcome, so the next attempt subscribes again.
- The client does not follow `unsubscribe()` calls. A filter that the application removed comes back on every connection on which the client makes its subscriptions. Before, that was only a CONNACK with Session Present false. Now it is also a resume after a failed attempt.
- The client sends every SUBSCRIBE with Retain Handling 0, and `SubscribeOptions` has no field for another value. A repeated SUBSCRIBE therefore makes the broker send the matching retained messages again (MQTT-3.8.4-4). Update, 28 December 2026: `retainHandling` is an option of `subscribe()` and of each entry of `subscriptions` now, and 0 stays its default.
- No field of the error names a refused CONNACK, and this pull request adds none. The client takes an attempt for refused when it ends before `connect()` resolves with a fatal `ERR_MQTT_REFUSED` error that has no `cause`. A refused SUBACK, PUBACK or PUBREC is not fatal, and the fatal copy that ends a session after a handler rethrew one has the original as its `cause`. A review found both cases as holes of a check on the code alone. An error with those three properties that the application throws before `connect()` resolves still counts as a refused CONNACK.
- `resetSession()` needs no rule of its own. It makes the next CONNECT send Clean Start true, and the CONNACK then carries Session Present false.

What follows: a journal for #14 has to store the value with the session, and it has to treat a process that stops during an attempt as an attempt that failed. A Retain Handling option for subscriptions would let a caller avoid the repeated retained messages. [Reconnecting](../docs/reconnect.md#sessions) is the guide.

## QoS 2 in both directions

Written on 28 November 2026 (UTC), for [#13](https://github.com/dvkam/mqtt/issues/13). The owner asked in a working session for QoS 2 on an active process. The request named both exchange directions, duplicate PUBLISH and PUBREL, a failed PUBREC that frees its quota slot, replay by phase after a resume and no second local delivery. The request left the handler shape, the delivery point, the meaning of PUBCOMP reason 0x92 and the content of the public codec to the pull request. The options below were not put to the owner as a question. The pull request author chose among them, and the owner has not accepted them yet. Status: in the pull request for `feat/qos2`, not merged when this entry was written.

Question: how does an application receive QoS 2 messages?

| Option | Trade-off |
| --- | --- |
| A new `onQosTwoMessage` handler with a `QosTwoMessage` type (chosen) | It mirrors `onQosOneMessage`, so each handler has one literal `qos` and existing callers change nothing. A QoS 2 subscription also delivers QoS 1 publications at QoS 1, so `subscribe(topic, { qos: 2 })` requires both handlers and rejects otherwise. |
| One handler for QoS 1 and QoS 2 | One option to set, but `onQosOneMessage` promises `qos: 1` in its type, so widening it breaks callers, and a second combined handler would give QoS 1 two ways in. |
| Require only `onQosTwoMessage` for a QoS 2 subscription | Fewer options for a caller whose publishers all use QoS 2. A QoS 1 publication on that subscription would then get no PUBACK, and with Receive Maximum 1 it would block every later QoS 1 and QoS 2 delivery. |

Update, 28 December 2026: the entry "One `onMessage` handler for every QoS" replaces this choice.

Reason given by the pull request author: the separate handler keeps the public types exact and adds no break, and the two-handler rule fails at `subscribe` instead of stalling the broker later.

Question: what does a session end report for a QoS 2 publication in flight?

| Option | Trade-off |
| --- | --- |
| `UncertainPublication` gains `qos`, and `acknowledged` is true once a PUBREC below 0x80 arrived (chosen) | One flag keeps one meaning at both QoS levels, which is that the broker accepted the publication. With `qos: 2` it also tells the phase, because an accepted QoS 2 publication continues with PUBREL and any other with PUBLISH. Existing readers of `acknowledged` keep working. |
| A separate `phase` field | It names the phase directly, but it repeats what `qos` and `acknowledged` say, and QoS 1 entries would need a value that means nothing for them. |

Reason given by the pull request author: the existing flag already answered whether the broker has the message.

Consequences, added by the pull request author:

- The client records the Packet Identifier of an inbound QoS 2 PUBLISH before the handler runs and sends PUBREC after the handler fulfills. MQTT 5 section 4.3.3 also allows storing the message and delivering it at PUBREL. That costs memory per message and delays delivery until the second round trip. Recording after the handler would let a duplicate PUBLISH on a later connection start a second handler call while the first still runs. A handler that fails removes its own delivery, so a resumed session delivers the message again with `dup: true`. Each delivery has a token, so a handler that settles after its connection ended cannot change a later message that got the same Packet Identifier. One case stays open. A handler that fails after a later connection already answered the duplicate does not get the message again.
- The publish promise resolves on PUBCOMP with reason 0 or 0x92. Reason 0x92 says the broker no longer knows the identifier, which happens when it released the message and its first PUBCOMP was lost. The PUBREC had accepted the message by then, so the client does not report a failure.
- A PUBREC with a reason of 0x80 or above rejects the publish with `ERR_MQTT_REFUSED` and `fatal: false`, as a refused PUBACK does. No new error code was added.
- A second PUBREC for an exchange and a PUBCOMP without an exchange are ignored, as an unmatched PUBACK is. A PUBREC below 0x80 for an identifier without an exchange gets PUBREL with reason 0x92, and a PUBREL for an unknown identifier gets PUBCOMP with reason 0x92, because MQTT 5 defines that reason for both packets. A PUBREL that arrives while the handler still runs is a protocol error with reason 0x82.
- The reconnecting client reports a continued QoS 2 exchange through two new event kinds, `pubrec` and `pubcomp`, with the fields of the `puback` event. A `switch` over `event.kind` without a `default` branch no longer compiles as exhaustive.
- `SubscribeOptions.qos`, `SubscribeResult.grantedQos` and `SubscriptionIntent.qos` widen to `0 | 1 | 2`. A SUBACK that grants less than the request resolves with the granted QoS. Before, a QoS 1 request resolved only with a grant of 0 or 1, which is the same rule.
- The public `durable-mqtt/codec` entry now encodes and decodes QoS 2 PUBLISH, PUBREC, PUBREL and PUBCOMP, so `ClientPacket` and `BrokerPacket` gain three commands. The session needs the encoder, and a codec that decodes four packets it cannot encode would give a custom broker test double no way to answer. The codec still tracks no exchange.
- QoS 2 is not an opt-in import. `publish(topic, payload, { qos: 2 })` is a runtime option, so a bundler cannot drop the exchange code, and every client carries it. [QoS 2](../docs/qos2.md#cost) has the measured size.
- The drain deadline message changed from `MQTT QoS 1 drain expired. Delivery outcome is unknown` to `MQTT publish drain expired. Delivery outcome is unknown`, because one error now rejects QoS 1 and QoS 2 publications. The code stays `ERR_MQTT_TIMEOUT`.
- The session state keeps the phase of each outbound QoS 2 exchange and the inbound identifiers that wait for PUBREL. It drops the payload of a publication when its PUBREC arrives.
- A resumed session sends every stored PUBREL whatever the broker's Receive Maximum is, because MQTT 5 section 4.9 lets the quota hold back only PUBLISH packets. The exchanges still fill quota slots, so a PUBLISH waits for their PUBCOMPs.
- A PUBCOMP ends an exchange only once the client handed its PUBREL to the transport. An earlier one is ignored, so the exchange stays stored and a later connection finishes it.
- Update, 29 December 2026. The client answers successful PUBREC and PUBREL packets during the drain (MQTT-4.3.3-4 and MQTT-4.3.3-11). DISCONNECT ends the replies (MQTT-3.14.4-1). See the [remaining limit](../docs/qos2.md#known-limit).

What follows: [QoS 2](../docs/qos2.md) is the guide. The journal that survives a process restart is #14, and it has to store the same phases and inbound identifiers. The session binding reports each step of an inbound delivery, so a journal can store a Packet Identifier when the handler fulfilled and not before.

Update, 28 November 2026: [#204](https://github.com/dvkam/mqtt/pull/204) merged this work on 28 November 2026.

Update, 28 November 2026: the entry "End the session on a PUBLISH the client cannot acknowledge, and hold the PUBREC of a duplicate" closes the open case of the first consequence. A resumed session now holds the PUBREC of the duplicate until the handler of the earlier connection settles. It also makes `onQosTwoMessage` without `onQosOneMessage` an argument error, where this entry required both handlers only at `subscribe`.

## Target ES2025 and support Node 26 only

Decided on 26 November 2026 (UTC), for [#55](https://github.com/dvkam/mqtt/issues/55) and the compile target item of [#159](https://github.com/dvkam/mqtt/issues/159). The owner gave this instruction in a working session, and no question with options preceded it, so the table marks no recommended option. Earlier that day the owner had asked for a newer ECMAScript version so that library code can call `findLast`, and [#189](https://github.com/dvkam/mqtt/pull/189) raised the target from ES2020 to ES2023. The owner then wrote: "why not use es2025? ... set to supported node version only stable lts v26 and consumer checks ... move to es2025". [#192](https://github.com/dvkam/mqtt/pull/192) made that change. Status: #189 and #192 merged on 26 November 2026.

Question: which ECMAScript version does the build target, and which Node versions does the package support?

| Option | Trade-off |
| --- | --- |
| ES2020 output and Node 22.12, 24 and 26, as before | The widest reach. Library code cannot call a method newer than ES2020, and CI keeps a consumer job for Node 22 and 24. |
| ES2023 output and the same Node range, as #189 left it | Node 22.12 runs all of ES2023, so `findLast` is usable. ES2024 and ES2025 methods are not. |
| ES2025 output and Node 26 only (chosen) | Library code may call Set methods, iterator helpers and `Promise.try`. An install on Node 22 or 24 fails under `engine-strict` and warns without it. A browser needs Chrome 136, Firefox 138 or Safari 26 for every ES2025 feature. |

Reason given by the owner: the library should be modern and fast, and it has no consumers yet, so the baseline can still change.

Consequences, added by the pull request authors:

- `tsconfig.json`, the consumer type fixtures and the packed consumer use ES2025. The browser fixtures use ES2025 with DOM. [Toolchain verification](toolchain-baseline.md#toolchain-verification) records the browser versions.
- The `lts-consumers` CI job for Node 22 and 24 is gone, and the packed-consumer job installs the tarball with `--engine-strict`.
- At 8398718 the 52 emitted JavaScript files are byte for byte the same with `target` ES2023 and with ES2025, so the higher target adds no syntax to the output yet.
- ES2022 and later output keeps class fields as native fields. The optional `MqttError` fields use `declare`, so an error without a reason code has no `reasonCode` key.
- #192 set `engines.node` to `^26.0.0`. Every CI job runs the Node version in `.node-version`, 26.13.0, and #55 asks that the declared minimum minor is a tested one. [#198](https://github.com/dvkam/mqtt/pull/198) therefore narrows `engines.node` to `^26.13.0`. The pull request author recommended the narrowing. On 28 November 2026 the owner answered "go with all your recommendations" to a question that named the `^26.13.0` range. A CI job on an earlier Node 26 minor would let the range widen again.

What follows: the scheduled browser job has not run since the target left ES2020, so CI has not yet loaded this output in Chromium, Firefox and WebKit, which #159 asks for.

## Resume a session with an in-memory session state

Decided on 26 November 2026 (UTC), for [#12](https://github.com/dvkam/mqtt/issues/12) and the first part of [#14](https://github.com/dvkam/mqtt/issues/14). The owner asked in a working session for in-process session resumption to be built: the Clean Start and Session Expiry options, a session state with a small interface, both Session Present mismatches, the smaller packet limit on resume and an explicit session reset. The request proposed that a resent publication does not settle its original publish promise and that the reconnect events report its outcome. The options below were not put to the owner as a question. The pull request author chose among them, and the owner has not accepted them yet. Status: in the pull request for `feat/session-resume`, not merged when this entry was written.

Question: where does the client keep the QoS 1 publications that a resumed session must send again, and who can reach them?

| Option | Trade-off |
| --- | --- |
| A public opaque `SessionState` from `createSessionState()`, passed as the `sessionState` factory option, with an internal store interface behind it (chosen) | Each factory reaches the state through a typed option, so a one-shot factory can resume too, and a caller's `create` function passes it on as it passes `onSessionEnd`. Callers can read `inFlight`. The type carries a brand under a unique symbol that the package does not export, so callers cannot build one, and the client also checks at runtime that `createSessionState()` made it. #14 can change the internal store without a break. |
| Keep the state inside `createReconnectingClient` and pass it to the factory through a hidden channel, such as a symbol key or a map keyed by the attempt's `onSessionEnd` | No new public type, but the channel breaks without notice when a caller's `create` function copies the options field by field, and one-shot factories cannot resume. |
| A public store interface that callers implement | A caller could persist the state now, but the synchronous interface would not fit the fenced, asynchronous journal that #14 needs, so #14 would break it. |

Reason given by the pull request author: the explicit option keeps the factories self-contained and leaves the store interface free for #14.

Consequences, added by the pull request author:

- The internal `SessionBinding` in `src/sessionState.ts` holds the in-memory `Map` from Packet Identifier to the publication and the steps that use it: claim, resume, record, settle, forget and drop. Since the decision of 28 December 2026, a one-shot client also includes `bindSessionState` for a positive interval set by the broker. A connection records a copy of each QoS 1 publication before its first write and deletes it when its PUBACK arrives. Copying keeps the payload safe after the publish promise settles, and costs 380 to 470 sampled heap bytes per QoS 1 publish in an in-memory benchmark with a 16-byte payload. That cost arises only with a `sessionState` or a positive effective Session Expiry Interval.
- The state is claimed before the transport opens and released when the open fails, so a state that another connection holds rejects without opening a transport. `cleanStart: false` needs a `sessionState`, because MQTT-3.2.2-4 makes a client without session state close on Session Present true.
- Resends go out one at a time, each after the write of the one before it settled. New QoS 1 publications stay queued, unstored and cancelable, and new QoS 0 publications wait before their write deadline starts, until every resend was written. Then the QoS 0 publications go out, followed by the QoS 1 publications in call order. MQTT orders publications only within one QoS level. The default publication write budget, 1 MiB minus the 128 KiB control reserve, is smaller than the default admission limit of 1 MiB, so stored publications written back to back could exceed it. On TCP and `ws`, where a write settles once the socket took the bytes, the wait keeps one resend at a time in the native buffer, so memory stays bounded by one stored publication and nothing is written twice on one connection. The pull request author chose this over exempting resends from the budget, which could fill the native buffer past the control reserve and then end the session on its next PUBACK. A resend the budget still refuses, such as one larger than the budget or one behind a browser `bufferedAmount` that has not drained, ends the connection with `ERR_MQTT_SESSION_CONFLICT`. The publication keeps its Packet Identifier in the state, and `resetSession()` is the remedy when the refusal repeats.
- `createReconnectingClient` gains `resume`, which reads `sessionExpiryInterval` from the factory options and replaces `cleanStart` and `sessionState` on each attempt. The `connected` event gains `resumed`, `resent` and `dropped`, and a new `puback` event reports the broker's answer to each resent publication. `client.resetSession()` makes the next attempt start a new session.
- A resent publication does not settle its original publish promise, which rejected when its session ended. Its outcome arrives in the `puback` event.
- A stored publication larger than the new Maximum Packet Size, a retained stored publication when CONNACK sets Retain Available 0, or a broker whose Maximum QoS is now 0 ends the connection with the new code `ERR_MQTT_SESSION_CONFLICT` before any PUBLISH. The client writes DISCONNECT with reason 0, which the error carries as `reasonCode`, so the broker keeps the session and does not publish the Will. The reconnecting client retries this code within `maxAttempts`, and the stored publications stay for a later resume or a reset.
- `cleanStart`, `sessionExpiryInterval` and `sessionState` reject with `ERR_MQTT_INVALID_ARGUMENT`, as the Will and the password do, and not with the `RangeError` that the numeric options had then.
- At the time of this decision, the client sent no Topic Alias and advertised a Topic Alias Maximum of 0. [Outbound Topic Aliases](../docs/outbound-topic-aliases.md) now have their own connection-local map when enabled.

What follows: the fenced journal that survives a process restart is #14, which waits for QoS 2 in #13. The finite models in `verification/` still assume Clean Start true.

Update, 28 November 2026: [#196](https://github.com/dvkam/mqtt/pull/196) merged this work on 27 November 2026. In the working session of 26 November the owner had asked for it to follow the same flow as the reconnect work, which merges once review and CI pass. The options above were still not put to the owner as a question.

Update, 28 November 2026: [#207](https://github.com/dvkam/mqtt/pull/207) changes when a resumed session gets its subscriptions, and the `connected` event can list outcomes in `subscriptions` while `resumed` is true. [Subscribe on a resumed session unless the client knows that the session holds the subscriptions](#subscribe-on-a-resumed-session-unless-the-client-knows-that-the-session-holds-the-subscriptions)

Update, 29 November 2026: a state that holds no session now closes the connection on Session Present true, and a state belongs to the Client Identifier of its session. The entry "Close on a broker session that the session state does not hold, and bind the state to a Client Identifier" has the options.

## Check a reconnecting client from an optional page lifecycle adapter

Decided on 26 November 2026 (UTC), for [#32](https://github.com/dvkam/mqtt/issues/32). The options below were not put to the owner as a question, and the owner did not choose among them. The pull request author chose the API. The owner accepted the choice by asking for the reviewed work to be merged. This entry and the next were decided together. Status: in the pull request for `feat/page-lifecycle`, not merged when this entry was written.

Question: how does a reconnecting client in a browser notice a stale connection, and skip its backoff, when the page comes back?

| Option | Trade-off |
| --- | --- |
| `watchPageLifecycle(client, options)` in `durable-mqtt/browser`, which pings on return and calls a new `retryNow()` (chosen) | The clients listen for no page event, and a bundle without the import does not grow. `ReconnectingClient` gains one method. A stale session ends only at its ping deadline, and a session that answers slower than `timeoutMs` ends too. |
| The reconnecting client listens for page events itself | No extra import, but every browser bundle and every Node process carries browser event code. |
| The application aborts the client's `signal` on hide and builds a new client on return | No API change, but each return builds a new client, so the old client's uncertain publications never reach a connected event. |

Reason given by the pull request author: #32 asks to keep page and navigation events in the playground or an optional browser adapter. A ping is the only check that works without knowing how long the device slept, because `performance.now()` can leave sleep out.

Consequences: `retryNow()` counts its attempt toward `maxAttempts` and does nothing unless the client waits for its timer. The adapter reports each return to `onReturn` with the elapsed monotonic time. `checkAfterMs`, 0 by default, lets an application skip the check after a short absence. The ping cannot have its own deadline, because only the session can end itself and its deadline is `timeoutMs`. [Page lifecycle](../docs/page-lifecycle.md) lists what was checked in Chromium and the gaps.

What follows: Firefox and WebKit lifecycle tests, and the playground panel in #191.

Update, 28 November 2026: [#195](https://github.com/dvkam/mqtt/pull/195) merged this work on 26 November 2026.

Update, 28 November 2026: the `browsers` CI job runs the lifecycle check in Chromium, Firefox and WebKit, and the hidden tab check hides, throttles, freezes and discards a Chromium tab. No check failed in the adapter, so the adapter did not change. Playwright's Firefox and WebKit builds do not use the back-forward cache, so their cache stays a manual check. One measured limit follows from this decision. When a return finds an attempt open, the adapter does nothing, and after the overdue deadline ended that attempt the client waits its backoff delay. Whether the next attempt should start at once in that case is an open question for the owner, and this pull request does not answer it. The reviewer sketched a one-shot flag in the reconnecting client, which `retryNow()` sets when it is called while an attempt opens and which the client uses once to skip the delay after that attempt fails. It would change the documented contract of `retryNow()`, and a tab that flaps while the broker is down would use up `maxAttempts` faster. [Page lifecycle](../docs/page-lifecycle.md) has the measurements and the manual checks.

## Leave the connection open when the page enters the back-forward cache

Decided on 26 November 2026 (UTC), for [#32](https://github.com/dvkam/mqtt/issues/32), together with the previous entry and accepted the same way. Status: in the pull request for `feat/page-lifecycle`, not merged when this entry was written.

Question: what does the adapter do on a `pagehide` whose `persisted` is true?

| Option | Trade-off |
| --- | --- |
| Leave the connection, and check it on `pageshow` (chosen) | The adapter keeps the reconnecting client. Chromium 158 keeps the page in the cache with its WebSocket and fails the socket on restore. The broker counts the client as connected until then, and publishes the Will when the connection ends. |
| Disconnect on `pagehide` | The broker receives DISCONNECT. A reconnecting client cannot connect again after a disconnect, so the adapter would have to build a new client on `pageshow`. |
| Abort the connection on `pagehide` and resume on `pageshow` | Needs a pause state in the reconnecting client, which has none. |

Reason given by the pull request author: in Chromium, the only engine the author could run, an open WebSocket did not keep the page out of the cache, so a disconnect would gain no cache eligibility there. An application that needs DISCONNECT can disconnect in its own `pagehide` handler.

What follows: the same check in Firefox and WebKit, where an open WebSocket may block the cache or close at another time.

Update, 28 November 2026: [#195](https://github.com/dvkam/mqtt/pull/195) merged this work on 26 November 2026.

## Keep retrying when the broker is unreachable

On 28 December 2026 the owner chose unlimited attempts by default for `createReconnectingClient`. A gateway can start before its broker, so the same policy applies before and after the first connection. With the old limit of ten attempts a long outage could leave the gateway offline after the broker recovered.

The delay still grows up to `maxDelayMs`. The [stop reasons](../docs/reconnect.md#retries) still apply. In Node the timer keeps the process alive. Applications that need to give up can set a finite `maxAttempts`, abort the signal or call `disconnect()`. A one-shot factory still makes one attempt.

## Reconnect with a supervisor that builds a factory per attempt

Decided on 26 November 2026 (UTC), for [#12](https://github.com/dvkam/mqtt/issues/12). The owner asked in a working session for reconnect to be built and merged once review and CI passed. The options below were not put to the owner as a question, and the owner did not choose among them. The pull request author chose the API. The owner accepted the choice by asking for the reviewed work to be merged. Status: in the pull request for `feat/reconnect`, not merged when this entry was written.

Question: how does a caller keep a connection when each factory opens one session?

| Option | Trade-off |
| --- | --- |
| `createReconnectingClient(create, options, reconnect)`, which calls a factory function for each attempt and hands out each session (chosen) | The factories and their promise identity stay unchanged, and a connected session adds no work per publish. A caller must call `session()` again after an end. |
| A stable facade that forwards `publish` and the other calls to the current session | One object to hold, but every call goes through a wrapper, session boundaries are hidden, and calls made while disconnected need a new error code. |
| Let a factory's `connect()` open again after its session ends | Breaks the documented rule that repeated `connect()` calls return the same promise. |

Reason given by the pull request author: #12 asks for explicit session outcomes and no replacement publish, which a facade would hide.

Consequences: `SessionEnd` gains an optional `uncertain` list of QoS 1 publications that were in flight, without their payloads, so the event stays readonly. The retry and stop lists in [reconnecting](../docs/reconnect.md) are the pull request author's choice too, and the owner accepted them the same way. Every attempt opens a clean session.

What follows: resuming a session with Clean Start false is #14. Page lifecycle events in the browser are #32.

Update, 26 November 2026: the pull request for `feat/session-resume` adds the `resume` option, so later attempts can send Clean Start false and share one session state. [Resume a session with an in-memory session state](#resume-a-session-with-an-in-memory-session-state)

Update, 28 November 2026: [#190](https://github.com/dvkam/mqtt/pull/190) merged this work on 26 November 2026, and [#196](https://github.com/dvkam/mqtt/pull/196) merged the `resume` option on 27 November 2026.

## Publish takes bytes, retain and the MQTT 5 PUBLISH properties

Decided on 26 November 2026 (UTC), for [#151](https://github.com/dvkam/mqtt/issues/151). The owner proposed the design in the "Proposed fix" section of #151. On 26 November, in a working session, the owner asked for the work to be merged once review and CI passed. Status: in the pull request for `feat/publish-bytes-properties`, not merged when this entry was written.

Question: how does a caller publish bytes, set retain and attach MQTT 5 properties?

| Option | Trade-off |
| --- | --- |
| `publish(topic, string \| Uint8Array, options)` with retain and the PUBLISH properties in `PublishOptions` (chosen, recommended in #151) | One call for text and bytes. A received message can be passed back as the options. `PublishOptions` changes from a QoS union to one interface. |
| A separate `publishBytes` method | Keeps the old signature, but splits the API and its option checks. |

Reason given in #151: callers cannot send bytes, retain or properties, and a lone surrogate silently changes on the wire.

Consequences: a string with an unpaired surrogate, an invalid property and `retain` without broker support each reject with `ERR_MQTT_INVALID_ARGUMENT` before admission. A QoS 0 publish honors a signal that is already aborted. Admission counts the property section. The client keeps a reference to a byte payload and to Correlation Data until it writes the PUBLISH, so callers must not change them before the publish settles. #151 does not say whether to copy.

What follows: the client does not yet check a PUBLISH against the broker's Maximum Packet Size from CONNACK.

Update, 26 November 2026: the pull request for `fix/maximum-packet-size` checks each PUBLISH, SUBSCRIBE and UNSUBSCRIBE against the broker's Maximum Packet Size. A larger packet rejects with `ERR_MQTT_CAPACITY` and `fatal: false` before the publication or subscription takes a slot, and before anything is written. [Outgoing admission](../docs/outgoing-admission.md#maximum-packet-size)

Update, 28 November 2026: [#188](https://github.com/dvkam/mqtt/pull/188) merged this work on 26 November 2026, and [#194](https://github.com/dvkam/mqtt/pull/194) merged the Maximum Packet Size check on 27 November 2026.

## Every client accepts a text or byte password

Decided on 26 November 2026 (UTC), for [#146](https://github.com/dvkam/mqtt/issues/146). The owner's comment on #146 described the browser change only. Widening the Node and custom transport types goes further than that comment and was not put to the owner as a separate question. On 26 November, in a working session, the owner asked for the work to be merged once review and CI passed. Status: in the pull request for `feat/browser-password`, not merged when this entry was written.

Question: how does a browser application pass a password, and where is it checked?

| Option | Trade-off |
| --- | --- |
| Add `password: string \| Uint8Array` to the browser options only, as the #146 comment described | The smallest change, but the browser converts text on its own and the Node clients still check the length only in the encoder, after the socket opens. |
| Accept text or bytes in the shared core for every client and check it before `open` (chosen) | One rule for TCP, `ws`, the browser and custom transports. `TcpClientOptions`, `WebSocketClientOptions` and `ByteClientOptions` widen from `Uint8Array` to `string \| Uint8Array`. |

Reason given by the pull request author: the core already owns the other option checks that run before I/O, and one accepted type for every client is simpler than a browser-only conversion. The owner accepted the choice by asking for the reviewed work to be merged.

Consequences: a password over 65,535 bytes or of another type rejects `connect()` with `ERR_MQTT_INVALID_ARGUMENT` before the transport opens. The core copies the bytes, so a later change to the caller's array does not reach the wire. MQTT 5 allows a password without a username, and the client sends it that way.

What follows: nothing for this decision.

Update, 28 November 2026: [#187](https://github.com/dvkam/mqtt/pull/187) merged this work on 26 November 2026.

## Drain active QoS 1 exchanges before disconnect

Decided on 26 November 2026 (UTC), for [#147](https://github.com/dvkam/mqtt/issues/147). The proposal was written on 25 November. On 26 November, in a working session, the owner asked for the reviewed work to be merged once review and CI passed. Status: in the pull request for `feat/verified-mqtt-session-updates`, not merged when this entry was written.

Question: what happens to publications that are still waiting for PUBACK when the caller disconnects?

| Option | Trade-off |
| --- | --- |
| Send DISCONNECT at once | Shutdown starts at once. An earlier publication can lose its broker outcome even if PUBACK is about to arrive. |
| Drain every queued and active publication | More work completes, but the client keeps sending after the caller asked to stop. |
| Drain active exchanges within a deadline (chosen, recommended) | Known broker outcomes are kept, and queued work is not sent. The connection can stay open until the drain deadline. |

Reason given: a PUBACK that is already on its way should settle its publication, and a caller who asked to stop should not see new sends.

Consequences: `disconnect()` takes `drain`, `drainTimeoutMs` and `reasonCode`. A publication that the drain gives up on rejects with `ERR_MQTT_TIMEOUT`, and its outcome is unknown. `drain: false` keeps the immediate DISCONNECT. [Disconnect options and outcomes](../docs/qos1-publish.md#disconnect-with-active-publications)

Update, 29 December 2026. Calling `disconnect()` stops new deliveries. Queued and new messages stay unanswered because the broker must be able to send them again on resume. MQTT-4.5.0-2 requires acknowledgment but sets no deadline. No diagnostic reports these unfinished deliveries.

The client still answers a repeated QoS 2 PUBLISH for an earlier delivery. A handler that fulfills during the drain still gets its PUBACK or PUBREC. A session file must commit before PUBREC or PUBCOMP. Waiting for the handler could deadlock a handler that awaits `disconnect()`, so the drain waits only for outbound exchanges and commits that hold back PUBREC or PUBCOMP. They share one deadline. A protocol error during the drain replaces the requested DISCONNECT reason and rejects `disconnect()`. If DISCONNECT goes out first, no reply follows.

Update, 28 November 2026: [#185](https://github.com/dvkam/mqtt/pull/185) merged this work on 26 November 2026.

## Derive the default WebSocket message limit from the packet limit

Decided on 26 November 2026 (UTC), for [#150](https://github.com/dvkam/mqtt/issues/150). The proposal was written on 25 November. On 26 November, in a working session, the owner asked for the reviewed work to be merged once review and CI passed. Status: in the pull request for `feat/verified-mqtt-session-updates`, not merged when this entry was written.

Question: how large may one WebSocket message be by default, and may a caller set it below the MQTT packet limit?

| Option | Trade-off |
| --- | --- |
| Default to twice the packet limit and allow a smaller explicit limit (chosen, recommended) | Two packets that are each valid fit in one message. A caller can still bound native message assembly below the packet size, because the decoder joins an MQTT packet split across messages. |
| Default to twice the packet limit and reject a smaller explicit limit, as #150 proposes | The configuration is simpler to explain, but a supported way to bound message assembly is lost. |

Reason given: a broker can split one MQTT packet across several WebSocket messages, and the tests cover that case. Rejecting the smaller limit would remove a working configuration. [Independent limits](websocket-packet-input.md#independent-limits)

Consequences: this departs from the #150 acceptance item that asks to reject a message limit below the packet limit.

What follows: nothing for this decision.

Update, 28 November 2026: [#185](https://github.com/dvkam/mqtt/pull/185) merged this work on 26 November 2026.

## Register a Will in CONNECT

Decided on 26 November 2026 (UTC), for [#161](https://github.com/dvkam/mqtt/issues/161). The proposal was written on 25 November. On 26 November, in a working session, the owner asked for the reviewed work to be merged once review and CI passed. Status: in the pull request for `feat/verified-mqtt-session-updates`, not merged when this entry was written.

Question: how does a caller register a Will Message?

| Option | Trade-off |
| --- | --- |
| A `will` option on every client factory, validated before the transport opens (chosen, recommended) | One shape for TCP, `ws`, the browser and custom transports. An invalid Will fails before any I/O. |
| A Will only on the TCP client | Less code, but WebSocket and browser users cannot register one. |

Reason given: #161 asks for a Will on the supported clients, validated with the publish topic rules before any I/O.

Consequences: the broker owns delivery of the Will, including Will QoS 2, while the client keeps its QoS 0 and 1 profile. A normal `disconnect()` discards the Will, and reason code 4 asks the broker to send it. An invalid Will rejects `connect()` with `ERR_MQTT_INVALID_ARGUMENT`, and the original error is the cause. [Will messages](../docs/will-message.md)

What follows: nothing for this decision.

Update, 28 November 2026: [#185](https://github.com/dvkam/mqtt/pull/185) merged this work on 26 November 2026.

## Return the connection and subscription acknowledgment results

Decided on 26 November 2026 (UTC), for [#152](https://github.com/dvkam/mqtt/issues/152). The proposal was written on 25 November. On 26 November, in a working session, the owner asked for the reviewed work to be merged once review and CI passed. Status: in the pull request for `feat/verified-mqtt-session-updates`, not merged when this entry was written.

Question: how does a caller read what the broker accepted in CONNACK, SUBACK and UNSUBACK?

| Option | Trade-off |
| --- | --- |
| A frozen `connection` snapshot on the session, and results from `subscribe()` and `unsubscribe()` (chosen, recommended) | Callers read the effective client identifier, broker capabilities and granted QoS without a callback. Code that typed these calls as `Promise<void>` needs an update. |
| Diagnostics events only | No return type changes, but every caller has to correlate events to calls. |

Reason given: #152 asks `subscribe()` to return the SUBACK result and the session to expose the CONNACK result.

Consequences: the snapshot fills in MQTT defaults for properties the broker left out. The subscription registry keeps ownership of each acknowledgment, and the result resolves only after the write settles. [Public types](../docs/public-types.md#broker-acknowledgment-results)

What follows: refused SUBACK, UNSUBACK and PUBACK errors still carry no Reason String or User Properties, as docs/errors.md lists.

Update, 28 November 2026: [#185](https://github.com/dvkam/mqtt/pull/185) merged this work on 26 November 2026.

## Errors carry stable codes

Decided on 26 November 2026 (UTC), for [#155](https://github.com/dvkam/mqtt/issues/155). The owner proposed the design in the "Proposed fix" section of #155 on 12 November. On 26 November, in a working session, the owner asked for the reviewed work to be merged once review and CI passed. Status: the first part is in the pull request for `feat/stable-error-codes`, not merged when this entry was written.

Question: how does a caller tell a retryable rejection from one that ended the session without matching message text?

| Option | Trade-off |
| --- | --- |
| One `MqttError` class with a closed string `code` and a `fatal` flag (chosen, recommended in #155) | One `instanceof` check. Codes that used to be numeric move to `reasonCode`, which breaks readers of `ProtocolInputError.code`. |
| Keep plain errors and document the messages | No break, but every caller keeps parsing English text. |

Reason given in #155: callers can only compare `error.message`, and a capacity rejection and a timeout look the same.

Consequences: `ProtocolInputError` extends `MqttError`, so its reason code moves from `code` to `reasonCode`. Capacity rejections are no longer `RangeError`. [docs/errors.md](../docs/errors.md) lists each code.

The implementation departs from the #155 proposal in the places below. They were not put to the owner as separate questions:

- `fatal` defaults by code. Only `ERR_MQTT_CAPACITY`, `ERR_MQTT_INVALID_ARGUMENT` and a refused SUBACK, UNSUBACK or PUBACK are non-fatal.
- `ERR_MQTT_WRITE_BUDGET` is not in the union yet (see the update below), and the `WeakMap` in `src/nativeWriteBudget.ts` stays. A refusal leaves the session usable for a publication and ends it for a control packet, so the code alone would not say whether the session ended.
- Option validation still throws `RangeError` (see the update below). The choice is between a Node-style `RangeError` that also has a `code` and an `MqttError` that drops `instanceof RangeError`.
- When an `onMessage` or `onQosOneMessage` handler rethrows a non-fatal rejection, the session ends with a fatal copy that keeps the code and sets `cause` to the original.
- A refused SUBACK, UNSUBACK or PUBACK carries `reasonCode` only. #155 also asks for `reasonString` and `userProperties`, which only DISCONNECT and CONNACK carry so far.
- `ProtocolInputError` stays a subclass of `MqttError`, exported from `durable-mqtt/portable`, instead of becoming an alias. A caller's `instanceof ProtocolInputError` check keeps working.

Update, 28 December 2026: the pull request for `feat/complete-error-codes` gives a code to every error that the client creates, before the API is frozen. A later change of an error's class or code would break its readers.

- Invalid options report `ERR_MQTT_INVALID_ARGUMENT`. The check `instanceof RangeError` stops working for them. An invalid `drainTimeoutMs` or `reasonCode` of `disconnect()` had that code already, and its `cause` no longer holds a `RangeError`. One class for every error of the client was judged worth more than that check.
- A publication that the write budget refuses rejects with `ERR_MQTT_CAPACITY`. A refused control packet ends the session with `ERR_MQTT_TRANSPORT`. It does not use `ERR_MQTT_CAPACITY`, because that error rejects every pending call, and a caller that retries on `ERR_MQTT_CAPACITY` would retry on a session that ended.
- Broker input over a receive limit reports the new code `ERR_MQTT_RECEIVE_LIMIT`, for the same reason. The reconnecting client retries on it, as it did on the `RangeError`. A custom transport over `ws` that passes on the raw `RangeError` of `ws` now makes that client stop. It has to pass an error with the new code, as [the transport guide](../docs/byte-transport.md) says.
- Errors from outside the client keep their class. [docs/errors.md](../docs/errors.md#errors-from-outside-the-client) lists them.

What follows: [`test/uncoded-errors.test.ts`](../test/uncoded-errors.test.ts) fails when `src/` adds a plain error that its list does not name with a reason. Some tests still assert only the message of a rejection that has a code.

Update, 28 November 2026: [#183](https://github.com/dvkam/mqtt/pull/183) merged the first part on 26 November 2026. The gaps and the open #155 acceptance item listed above remain.

## Browser client takes on the Node inbound rules

Decided on 16 November 2026 (UTC), for [#171](https://github.com/dvkam/mqtt/issues/171). Status: step 4 of the #171 plan, not merged when this entry was written.

Question: once one framer and one transport core serve both platforms, does the browser client take on the Node inbound rules?

| Option | Trade-off |
| --- | --- |
| Adopt the Node rules (chosen, recommended) | Four browser behaviors change. |
| Keep the browser behavior | No browser change, but a browser-only profile of the inbound rules stays behind a packet-level seam. The direction check, the QoS shaping and the close rules stay written twice. |

Reason given: the alternative leaves the direction check, the QoS shaping and the close rules duplicated.

The four browser changes, compared with 351f172:

- AUTH becomes a protocol error with reason code 0x82, and the client sends DISCONNECT. At 351f172 the browser decoder rejects AUTH with a plain error and ends the session without a DISCONNECT.
- A QoS 1 PUBLISH that arrives without a QoS 1 handler is dropped. At 351f172 the browser throws `Unsupported incoming MQTT QoS 1`, which ends the session.
- A fixed header with invalid flags fails on its first byte, as the Node framer does. At 351f172 the browser decoder checks the header only after the packet is complete.
- A close that misses its deadline escalates to a forced close. At 351f172 the browser's close rejects with `MQTT WebSocket close timed out`.

What follows: step 4 lists each change in its pull request and pins it with a test.

Update, 18 November 2026: step 4 moved the browser client onto the core. A browser cannot force a WebSocket closed, so the fourth change above takes this form: a close that misses its deadline stops waiting and resolves. Besides the four changes above, the browser now treats a QoS 0 PUBLISH with DUP set as protocol error 0x81, drops a QoS 2 PUBLISH without a QoS 1 handler, and ignores PUBREC, PUBREL and PUBCOMP, as the Node clients do. The packet-limit error is a RangeError, an invalid packet limit names its range, an abort with a non-Error reason reads `WebSocket connection aborted`, and the timeout is validated before the packet limit. The browser also rejects a client-only packet on its first byte with 0x82 and DISCONNECT, a pre-aborted signal wins over invalid options, a non-canonical Remaining Length names the Remaining Length, and a forced close drops the close listener at once. Each change case in `test/browser-core-changes.test.ts` fails against the browser client before the move, and each case in its kept block passes against it.

## `ws` moves to its own entry, `durable-mqtt/ws`

Decided on 16 November 2026 (UTC), for [#171](https://github.com/dvkam/mqtt/issues/171). Status: step 3 of the #171 plan, not merged when this entry was written.

Question: where does the `ws` dependency go, so that TCP-only and browser applications neither install nor load it?

| Option | Trade-off |
| --- | --- |
| Optional peer, lazy import (recommended) | `createWebSocketClient` stays in the root entry and loads `ws` with a dynamic import when it connects. Without `ws` installed, the factory's `connect()` rejects with an install instruction. No import path changes. |
| Own entry `durable-mqtt/ws` (chosen) | `createWebSocketClient` moves to a new `durable-mqtt/ws` entry, with `ws` as an optional peer dependency. Callers change one import path. |
| Keep `ws` as a dependency | No change for users, but every install pulls `ws`. |

Reason given: the clearest separation.

Consequences, added by the author of this file:

- The root entry no longer refers to `ws` at all. With the lazy import it would still contain `import('ws')`, which a bundler tries to resolve. `durable-mqtt/browser` has no reference to `ws` under any of the options.
- Node WebSocket users change one import path and install `ws` themselves, because an optional peer is not installed automatically.
- If `ws` is missing, importing `durable-mqtt/ws` fails with Node's module-not-found error, unless step 3 adds a clearer message. The lazy import would have failed later, at `connect()`, with an install instruction.

What follows: step 3 adds the entry and a packed check that a TCP-only consumer never loads `ws`. Changes to `package.json` exports also fall under [#5](https://github.com/dvkam/mqtt/issues/5).

Update, 16 November 2026: step 3 added `durable-mqtt/ws` and made `ws` an optional peer dependency with the range `^8.22.1`, the tested version. The package has no runtime dependency left. A packed check installs the tarball without `ws` and confirms that every other entry loads and that `durable-mqtt/ws` fails with the module-not-found error naming `ws`. No clearer message was added.

Update, 26 November 2026: the dependency update raises the optional peer minimum to `8.23.0`. [ws 8.23.0](https://github.com/websockets/ws/releases/tag/8.23.0) fixes a remote memory exhaustion denial of service: a peer that floods Ping frames while reads are paused makes ws buffer Pong replies until the process runs out of memory.

Update, 28 December 2026: the [dependency audit](dependency-audit.md) raises the optional peer minimum and the tested version to `ws` 8.23.4. The [8.23.2](https://github.com/websockets/ws/releases/tag/8.23.2) and [8.23.4](https://github.com/websockets/ws/releases/tag/8.23.4) releases include denial of service fixes. Applications that import `durable-mqtt/ws` need to update `ws`. The other entries do not load it.

## One byte-level transport replaces the packet-level seams

Decided on 16 November 2026 (UTC), for [#171](https://github.com/dvkam/mqtt/issues/171). Status: step 5 of the #171 plan, not merged when this entry was written.

Question: the new byte-level transport makes the experimental packet-level seams redundant. Removing them is breaking. Remove them or keep them?

| Option | Trade-off |
| --- | --- |
| Remove them (chosen, recommended) | One way to plug in a transport. `PacketTransport` and `connectPortable` (`mqtt/portable`), `openBrowserTransport` (`mqtt/browser`) and `openMqttWebSocket` (`mqtt/websocket`) go away, with a migration table in [public-types.md](../docs/public-types.md). |
| Keep them, deprecated, for one more release | More code to maintain, and the old seams still do their own framing. |

Reason given: it avoids two parallel custom-transport APIs.

Consequences, added by the author of this file:

- Only the byte-level transport shares the framer and the inbound rules, so a packet-level seam would need its own docs, tests and fixes.
- The evidence in #171 counts 630 lines across the three adapters: 173 for TCP, 174 for `ws` and 283 for the browser. In each, 17 to 19 lines repeat the same calls. What differs is how each opens, writes to, measures and closes its socket.
- #171 cites MQTT.js issue 2038, which asks for a transport interface that takes `Uint8Array` and `Buffer` without wrapping and keeps reading and writing on separate objects. A Node `Duplex` adapts to the contract in about 14 lines.

What follows: the contract is in the [#171 plan comment](https://github.com/dvkam/mqtt/issues/171#issuecomment-6912613511), and its public documentation moves to [public-types.md](../docs/public-types.md) in step 5. The core calls an opener once per connection attempt, so a reconnect supervisor can call it again later. The core creates the read side before it calls the opener. The opener returns a write-only object. After the removal, `mqtt/websocket` exports only the `WebSocketOptions` type, and `mqtt/portable` keeps `ProtocolInputError` and the packet types. `mqtt/websocket` is the native WebSocket opener and is unrelated to the new `mqtt/ws` entry for the Node `ws` client.

Update, 18 November 2026: the owner chose to remove `openBrowserTransport` and its types from `mqtt/browser` in step 4, when the browser client moves onto the core, instead of with the other seams in step 5. The recommended option was to keep it until step 5, so that each pull request has one kind of break. Step 5 still removes `PacketTransport`, `connectPortable` and `openMqttWebSocket`, and its migration table covers all removed seams.

Update, 29 December 2026: `mqtt/websocket` is gone too. It exported only the `WebSocketOptions` type, and since the removal of `openMqttWebSocket` no function accepted that type. An entry that exists at the freeze of the API would have to stay until the next major release.

Update, 24 November 2026: step 5 exposes `createTransportClient` through `mqtt` and `mqtt/portable`. The package documents a Node `Duplex` adapter. The WebSocket message limit stays with its adapters. The [migration table](../docs/public-types.md#migrate-removed-transport-hooks) lists a replacement for each removed export.

## The legacy `connect()` client is deleted

Decided on 15 November 2026 at 21:02 UTC, for [#164](https://github.com/dvkam/mqtt/issues/164) and [#159](https://github.com/dvkam/mqtt/issues/159). Status: done in [#170](https://github.com/dvkam/mqtt/pull/170). The #170 body and the closing comment on #164 date the decision 16 November. Why the dates differ is not recorded. #170 was opened at 21:08 UTC on 15 November, after the answer.

Question: the legacy root `connect()` was the last code that imported mqtt-packet at runtime. It was the MQTT.js-style `MqttClient` (275 lines) and the modules only it used, about 860 lines in 16 files. What happens to it?

| Option | Trade-off |
| --- | --- |
| Delete it (chosen, recommended) | The root `connect` export disappears, with `MqttClient`, its store, sequencer and option types. `createTcpClient`, `createWebSocketClient` and `createBrowserClient` remain. mqtt-packet becomes a development dependency that tests use as an independent reference. |
| Move it to `mqtt/legacy` | What #159 proposed. Bundles of the supported clients drop it, but mqtt-packet stays a runtime dependency for that entry. |
| Port it to the codec | No API removal and mqtt-packet becomes development-only, but it is the most work, spent on the path the supported clients replace. |

Reason given: `createTcpClient`, `createWebSocketClient` and `createBrowserClient` become the only ways to connect.

What follows: after #170 the package has one runtime dependency, `ws`, until step 3 of #171 makes it an optional peer. #170 also removed `pino` and `pino-pretty`, which no source file imported.
