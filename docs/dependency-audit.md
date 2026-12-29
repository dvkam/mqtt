# Dependency audit

On 28 December 2026 the [package](../package.json) had no required runtime dependencies. Only [`mqtt/ws`](../src/ws.ts) loads another package. Its [Node adapter](../src/websocketClient.ts) imports `ws`. Applications using that entry need `npm install ws@^8.23.4`. The browser uses its own WebSocket. The other five entries load in an installation without `ws`, as the [packed import test](../test/packed/tcp-only-check.mjs) checks.

## What changed

The [ws 8.23.2](https://github.com/websockets/ws/releases/tag/8.23.2) and [8.23.4](https://github.com/websockets/ws/releases/tag/8.23.4) release notes report denial of service fixes. The old optional peer range accepted 8.23.0. The optional peer minimum and the development pin now match at 8.23.4, so CI tests the lowest allowed version. The other change updates `@types/node` from 26.6.10 to 26.6.12, the patch already in the codec fixture. No other package version changed in the lock.

A later update on 29 December 2026 moved TypeScript and tsrs from the beta to the stable 7.1 releases. It also updated Oxlint, Oxfmt, Vite and pnpm. TypeScript 7.1.2 emits the same JavaScript as the beta, byte for byte. Oxlint 1.100.0 reported eight new findings, and the pull request fixed them in the code. The package installs none of these tools.

## Development tools and the optional peer

The installed versions match the exact pins on Linux x64. The next column gives the [npm registry](https://registry.npmjs.org/) `latest` tag and its publication date. To repeat a lookup, run `npm view ws dist-tags time` and `npm view ws@8.23.4 license engines dist.tarball dist.integrity` with the package and version in question. No direct pin had an npm deprecation notice. Sizes are bytes in the compressed registry tarball of the installed version, before its dependencies. I checked the downloads against the registry integrity values. Node ranges come from each manifest. A blank range means the package gives none.

| Package | Installed | Latest and date | License | Node | Bytes | Use and decision |
| --- | --- | --- | --- | --- | ---: | --- |
| ws | 8.23.4 | 8.23.4, 2026-12-18 | MIT | >=10 | 36,752 | Upgrade. The WebSocket adapter, test peers and packed WS and WSS checks use it. The optional peer range is `^8.23.4`. |
| @types/node | 26.6.12 | 26.6.12, 2026-12-10 | MIT | | 480,435 | Upgrade. The Node sources and [consumer](../test/packed/consumer.ts) need Node declarations. A TypeScript application using the Node entries supplies its own. |
| @types/ws | 8.18.2 | 8.18.2, 2026-09-29 | MIT | | 6,029 | Keep. The adapter uses `ClientOptions` and `RawData`. The public declarations do not import `ws`. |
| mqtt-packet | 9.0.2 | 10.0.0, 2026-11-29 | MIT | | 31,293 | Keep. [Codec tests](../test/codec.test.ts) compare bytes and [QoS 1 tests](../test/qos1-publish.test.ts) generate broker packets. MQTT.js 5.18.1 declares `^9.0.2`. |
| oxfmt | 0.85.0 | 0.85.0, 2026-12-28 | MIT | ^20.19 or >=22.12 | 2,480,466 | Upgrade. The format and format:check scripts run its CLI. |
| oxlint | 1.100.0 | 1.100.0, 2026-12-28 | MIT | ^20.19 or >=22.12 | 386,676 | Upgrade. The lint scripts use the [project rules](../oxlint.config.mjs). |
| tsrs | 7.1.0 | 7.1.0, 2026-12-18 | Apache-2.0 | >=16.20 | 634,330 | Upgrade. Oxlint uses its type checker for the [type policy](type-policy.md). |
| typescript | 7.1.2 | 7.1.2, 2026-12-17 | Apache-2.0 | >=16.20 | 608,322 | Upgrade. The build runs tsc. [API checks](../lint/publicApi.ts) and [lint](../lint/typePolicy.ts) import the compiler API. |
| typescript-stable | 7.0.2 | 7.1.2, 2026-12-17 | Apache-2.0 | >=16.20 | 365,612 | Keep. This alias of TypeScript checks the oldest supported compiler in [browser builds](../test/packed/browser-build.ts) and [examples](../test/packed/quickstart-check.ts). |
| playwright | 1.65.1 | 1.66.1, 2026-12-17 | Apache-2.0 | >=20 | 909,830 | Keep. The packed browser tests, playground and codec comparison launch browsers. |
| vite | 8.4.6 | 8.4.6, 2026-12-24 | MIT | ^20.19 or >=22.12 | 657,516 | Upgrade. It builds the playground and the [browser](../test/packed/bundle-size.ts) and [server](../test/packed/ssr-check.ts) examples. |
| vitest | 5.1.2 | 5.1.2, 2026-11-25 | MIT | ^22.12 or ^24 or >=26 | 734,789 | Keep. The test script and the tests use it. |
| pnpm | 12.31.0 | 12.31.0, 2026-12-25 | MIT | >=18 | 1,317,389 | Upgrade. The packageManager field selects it for contributors and CI. |

The [playground manifest](../playground/package.json) has no dependency entries. CI installs only this checkout's `mqtt@0.1.0` tarball with `--no-save`. The [page](../playground/src/api.ts) uses `mqtt/browser` and `mqtt/portable`. Its [scripted broker](../playground/src/scripted.ts) uses `mqtt/codec`. Keep that install so the [smoke test](../playground/test/smoke.mjs) exercises the package exports. Vite, Playwright and TypeScript come from the root. Nothing from the playground ships.

## Codec comparison

The [fixture](codec-comparison/package.json) has its own [npm lock](codec-comparison/package-lock.json). Keep its copy of mqtt-packet at 9.0.2, as in the table above. [codecs.mjs](codec-comparison/codecs.mjs) compares it with the local build and two other codecs. The [runner](codec-comparison/run.mjs) uses Playwright from the root. These tools do not enter the package or the ordinary CI install.

| Package | Installed | Latest and date | License | Node | Bytes | Use and decision |
| --- | --- | --- | --- | --- | ---: | --- |
| buffer | 6.0.3 | 6.0.3, 2020-11-23 | MIT | | 23,108 | Keep. [workload.mjs](codec-comparison/workload.mjs) converts fixed bytes. [globals.mjs](codec-comparison/globals.mjs) supplies Buffer in Chromium. |
| events | 3.3.0 | 3.3.0, 2021-02-27 | MIT | >=0.8.x | 16,574 | Keep. The browser build of mqtt-packet and readable-stream needs EventEmitter. |
| process | 0.11.10 | 0.11.10, 2017-04-26 | MIT | >=0.6 | 4,669 | Keep. globals.mjs supplies process to that browser build. |
| esbuild-wasm | 0.28.2 | 0.28.2, 2026-08-08 | MIT | >=18 | 3,863,419 | Keep. The runner bundles the same workload for Node and Chromium without a native install script. |
| u8-mqtt-packet | 0.4.1 | 0.4.1, 2024-01-19 | BSD-2-Clause | | 100,501 | Keep. codecs.mjs uses its MQTT 5 packet context. |
| Opifex | [025d247](https://github.com/seriousme/opifex/tree/025d247a9397e0dba0625a456db7b8aa50e80069/mqttPacket), 2.4.1 | @seriousme/opifex 2.4.7, 2026-12-20 | MIT | >=24 | 231,055 | Keep. [setup.sh](codec-comparison/setup.sh) verifies the source archive by SHA-256 and extracts only mqttPacket. The size is for the archive. The npm name opifex belongs to another project. |

## Historical baseline

The [baseline](baseline/package.json) records an earlier MQTT.js measurement. Neither CI nor an application installs it. A separate `npm ci --ignore-scripts` reproduced the [lock](baseline/package-lock.json). Its `npm audit` reported two findings, one critical for Vite and one high for ws 8.22.1 through MQTT.js. I did not run that code. Keep the lock as historical evidence only. Before running a new baseline, use current versions, check the audit again and record separate numbers for the TCP loop and browser build in [measure.mjs](baseline/measure.mjs).

| Dependency | Requested | Installed | Latest and date | License | Node | Bytes | Use in the measurement |
| --- | --- | --- | --- | --- | --- | ---: | --- |
| mqtt | ^5.16.1 | 5.16.1 | 5.18.1, 2026-12-22 | MIT | >=16 | 445,770 | The script and [browser entry](baseline/browser.mjs) use MQTT.js. |
| playwright-core | 1.65.0 | 1.65.0 | 1.66.1, 2026-12-17 | Apache-2.0 | >=20 | 3,232,467 | The script launches Chromium. |
| vite | ^8.2.2 | 8.2.2 | 8.4.6, 2026-12-24 | MIT | ^20.19 or >=22.12 | 574,405 | The script builds the browser entry. |

## What the tools pull in

These are the main chains in the [pnpm lock](../pnpm-lock.yaml) and the codec lock. Their packages stay outside the application. Keep them through their parents. Updating a child alone can change which compiler runs or which bytes a comparison measures.

- `@types/ws` uses `@types/node`, which uses `undici-types` 8.9.0. These are declarations. The codec fixture reaches the same versions of `@types/node` and `undici-types` through `@types/readable-stream` 4.0.25.
- mqtt-packet uses `bl` 6.1.6, which uses `readable-stream` 4.8.0 and `buffer` 6.0.3. The stream brings in `events`, `process`, `abort-controller` 3.0.0 and `string_decoder`. The parser also uses `debug`. Neither install supplies the client's packet decoder.
- Vitest uses the same Vite as the playground. Its tests rely on Chai for assertions. Vite uses Rolldown for bundling and Lightning CSS and PostCSS for styles. Playwright delegates browser control to `playwright-core`. CI downloads the browsers in a separate step.
- The npm wrappers select platform binaries. On Linux x64 with glibc the two TypeScript binaries cost 11,185,715 and 9,669,334 compressed bytes for 7.1.2 and 7.0.2 respectively. The tsrs binary adds 17,582,408. The Oxlint and Oxfmt bindings add 7,276,541 and 4,312,128. Rolldown and Lightning CSS add 11,347,618 and 3,855,795. The lock also lists `@pnpm/exe.linux-x64` 12.31.0 at 29,416,560 bytes for the package manager. Adding the binaries for every platform would overstate one install.
- ws declares the optional native peers `bufferutil` and `utf-8-validate`. Neither appeared in the clean install or the packed consumer with ws.

These sizes exclude the binaries above. For two versions the root comes first and the codec fixture second.

| Parent and child | Installed | Latest and date | License | Node | Bytes |
| --- | --- | --- | --- | --- | ---: |
| @types/node uses undici-types | 8.9.0 | 8.14.1, 2026-12-04 | MIT | | 29,764 |
| mqtt-packet uses bl | 6.1.6 | 7.0.21, 2026-12-12 | MIT | | 20,881 |
| bl uses readable-stream | 4.8.0 | 4.8.0, 2026-10-08 | MIT | ^12.22 or ^14.17 or >=16 | 55,130 |
| mqtt-packet uses debug | 4.3.4 and 4.4.3 | 4.4.3, 2025-09-13 | MIT | >=6 | 13,252 and 13,449 |
| readable-stream uses string_decoder | 1.3.0 and 1.4.0 | 1.4.0, 2026-11-26 | MIT | | 4,622 and 4,574 |
| Vitest uses @vitest/mocker | 5.1.2 | 5.1.2, 2026-11-25 | MIT | | 62,407 |
| Vitest uses chai | 6.3.0 | 6.3.0, 2026-09-30 | MIT | >=18 | 30,712 |
| Vite uses rolldown | 1.2.19 | 1.6.0, 2026-12-23 | MIT | ^20.19 or >=22.12 | 205,330 |
| Vite uses lightningcss | 1.33.0 | 1.33.0, 2026-07-20 | MPL-2.0 | >=12 | 87,655 |
| Vite uses postcss | 8.5.32 | 8.5.35, 2026-12-11 | MIT | ^10 or ^12 or >=14 | 52,987 |
| Playwright uses playwright-core | 1.65.1 | 1.66.1, 2026-12-17 | Apache-2.0 | >=20 | 3,232,772 |
| Oxfmt uses tinypool | 2.2.0 | 2.2.0, 2026-09-13 | MIT | ^20 or >=22 | 14,283 |

## Workflow actions

The [CI workflow](../.github/workflows/ci.yml) uses all six actions. [Review policy](../.github/workflows/review-policy.yml) uses checkout and setup-node. Each major tag resolved to the latest release on the audit date. A tag can move. The links identify the exact commits checked. All six repositories were active in 2026, carry the MIT license and select `node24` in action.yml. That runtime runs the action itself. The test jobs select their own Node versions. The sizes are compressed GitHub source archives at those commits. None of the actions enters the npm package.

| Action and tag | Resolved release and date | Bytes | Use and decision |
| --- | --- | ---: | --- |
| [actions/checkout@v7](https://github.com/actions/checkout/tree/3d3c42e5aac5ba805825da76410c181273ba90b1) | 7.0.1, 2026-07-20 | 476,180 | Keep. It checks out the source and history for the change reports. |
| [actions/setup-node@v7](https://github.com/actions/setup-node/tree/8fccf151e3ba8038c300f83b40c8fd1e94f9c5ce) | 7.2.0, 2026-12-02 | 1,782,431 | Keep. It installs the Node version from .node-version and 24.24.0 for the second Ubuntu run. |
| [pnpm/action-setup@v6](https://github.com/pnpm/action-setup/tree/73e46992e05b19abd31f2f3c20e0e7370d762115) | 6.1.1, 2026-11-03 | 401,920 | Keep. It installs the project's pnpm for the platform, packed consumer, browser and playground jobs. |
| [actions/upload-artifact@v7](https://github.com/actions/upload-artifact/tree/cf430e030ddbb5b0abf93d22962f4752f3646cd9) | 7.0.2, 2026-10-07 | 1,912,504 | Keep. The packed consumer job saves the tarball. |
| [actions/download-artifact@v8](https://github.com/actions/download-artifact/tree/9000827ccba6bdab643e8b6fd33ac0654aef8333) | 8.0.2, 2026-10-07 | 1,025,860 | Keep. The EMQX job tests the same tarball. |
| [actions/cache@v6](https://github.com/actions/cache/tree/55cc8345863c7cc4c66a329aec7e433d2d1c52a9) | 6.1.0, 2026-06-26 | 2,925,110 | Keep. The models job checks the SHA-256 of the TLC jar even on a cache hit. |

All use `@actions/core`. Both artifact actions use `@actions/artifact`. Cache and the two setup actions depend on `@actions/cache`. The models job also downloads [TLC 1.7.4](https://github.com/tlaplus/tlaplus/releases/tag/v1.7.4) directly. Keep this 2,274,532-byte jar until [the model checks](../verification/check.ts) pass on Java 21 with [1.8.0](https://github.com/tlaplus/tlaplus/releases/tag/v1.8.0), including every expected counterexample.

## Installation and audit results

The [workspace settings](../pnpm-workspace.yaml) save exact versions, enforce strict peers and require [1,440 minutes of release age](https://pnpm.io/settings/dependency-resolution#minimumreleaseage). There are no exceptions. Leave [dependency builds](https://pnpm.io/settings/build#allowbuilds) unapproved unless a change explains the script, its inputs and why the package needs it. The clean Linux install recorded an empty `allowBuilds` and no pending builds. None of the 71 installed root packages or 21 codec dependencies declared preinstall, install or postinstall scripts. CI installs the packed consumer and playground with npm's `--ignore-scripts`. The codec setup uses the same flag. Its explicit archive download is separate.

The package manager itself is separate from those 71 packages. The [pnpm 12.31.0 manifest](https://registry.npmjs.org/pnpm/12.31.0) declares `node install.js` for both preinstall and postinstall. Contributors can use Corepack, as this audit did, and CI uses `pnpm/action-setup@v6`. Both read the `packageManager` pin before the frozen install.

I ran the original checks with Node 26.13.0, pnpm 12.23.0 and npm 11.20.0 on Ubuntu. The frozen installs left the lockfiles unchanged.

```sh
pnpm install --frozen-lockfile
pnpm list --depth Infinity
pnpm audit
pnpm build
bash docs/codec-comparison/setup.sh
(cd docs/codec-comparison && npm audit)
node docs/codec-comparison/run.mjs --check
```

Before the two updates, all 3,008 tests passed on Node 26.13.0. The type checks, lint, build and formatting also passed. After the updates, the same checks passed and the packed client completed the Mosquitto 2.0.22 tests over WS and WSS, including mutual TLS and a CONNECT proxy.

Before and after the updates, `pnpm audit` printed `No known vulnerabilities found`. Its JSON report counted 202 dependencies including platform alternatives. The codec fixture's npm audit reported zero known vulnerabilities. The Node and Chromium comparison results matched. Neither registry audit covers GitHub actions, source archives or browser downloads. The ws fixes above show why the registry report alone cannot decide an update.

## Transport choices

Keep the native TCP and TLS sockets. They already provide a duplex stream. [Duplex.from](https://nodejs.org/api/stream.html#streamduplexfromsrc) can combine separate streams, the job of [duplexify](https://github.com/mafintosh/duplexify). [stream.finished](https://nodejs.org/api/stream.html#streamfinishedstream-options-callback) can observe completion like [end-of-stream](https://github.com/mafintosh/end-of-stream). Neither helper would own the MQTT deadline, decide when to force close or reserve bytes for control packets. The [custom Duplex exchange](../test/packed/custom-transport.mjs), [cancellation tests](../test/node-cancellation.test.ts) and [drain tests](../test/native-wait.test.ts) cover those boundaries. Keep duplexify and end-of-stream out of the package.

Keep the browser's native WebSocket and ws in Node. In the [comparison](websocket-comparison.md), native Node failed the direct WSS exchange with Mosquitto 2.0.18 and passed through an HTTP/1.1 gateway. Reconsider when the native opener passes [direct WSS and client certificate checks](../test/packed/mosquitto-ws.sh), [a per-client proxy](../test/packed/websocket-proxy-check.ts) and [paused receiver checks](../test/packed/websocket-check.ts) on the supported Node versions. Keep the client's own Packet Identifier allocator. The [QoS 1 tests](../test/qos1-publish.test.ts) cover exhaustion and release.

## Deferred updates

- Playwright 1.66.1 emulates focus in every page, also when it connects with `noDefaults`. An emulated page never becomes hidden, so the [hidden tab check](../test/packed/page-lifecycle-hidden.ts) fails. Version 1.65.1 skips the emulation with that option. Before the update, drive that tab through a direct DevTools connection, as the check for a discarded tab does.
- Keep the measured codec versions until a separate run compares all [fixed inputs](codec-comparison.md) on Node and Chromium. Moving to mqtt-packet 10 also needs the broker peers and the wire tests to agree on the bytes. Keep the recorded results for version 9.
