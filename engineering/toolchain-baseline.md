# Baseline for the Node 26 migration

## Fork at 45a11b8

The pinned fork is `45a11b838853cde82abfe33f52873ad74a599b0d`. The npm lockfile installed with lifecycle scripts disabled. The locked TypeScript build on WSL and Node 26.13.0 exited 1 with 17 diagnostics. They include missing packet and reason-code exports, incompatible sequencer calls, an undeclared allocator and an incomplete disconnect class. The legacy integration suite imports the build output.

An isolated AVA test called `t.fail()`. AVA ran the assertion and exited 1. The old coverage and logging pipeline exited 0 when c8 failed during startup. Bash reported pipeline component statuses `1 0`. The inherited AVA setup also allows zero-assertion tests, and `test_publish.js` and `test_timeout.js` contain focused tests.

## Released MQTT.js comparator

The comparator used `mqtt@5.16.1`, `vite@8.2.2` and Node 26.13.0 on WSL. The Node client connected over loopback TCP using MQTT 5. A scripted peer accepted CONNECT and acknowledged each QoS 1 PUBLISH. The workload sent 256-byte payloads with one publish outstanding, warmed up with 200 publishes and measured three rounds of 2,000. Latency measures the publish promise through PUBACK.

| Round | Publishes per second | p99 ms |
|---|---:|---:|
| 1 | 14,075.13 | 0.2480 |
| 2 | 16,933.38 | 0.1724 |
| 3 | 20,355.85 | 0.1087 |

The Vite browser entry exports a function that calls `mqtt.connect(url, { protocolVersion: 5 })`. With a default import, the minified ESM output measured 419,157 bytes and gzip measured 108,960 bytes. The released package's named `connect` import failed to bundle. Chromium 156.0.8078.4 loaded the built ESM and received a successful MQTT 5 CONNACK from the scripted WebSocket peer. Sustained-load comparisons still need independent tests.

To reproduce, run `npm ci` in [the isolated comparator directory](../docs/baseline) and run `node measure.mjs` there with Node 26. Set `CHROMIUM_PATH` to a Chromium executable, or install Playwright's Chromium for the pinned driver. The fixture uses local ephemeral ports. [Raw results](baseline/results.jsonl)

For the same loopback fixture, use provisional budgets of at least 11,000 acknowledged publishes per second and p99 at most 0.4 ms on the same host. Require a smaller equivalent browser artifact in both byte measures. For the first sustained workload, start with a proposed library-owned queue cap of 4 MiB and 1,024 entries. Measure it under saturation before adopting it as a release default. The sequential loopback workload does not measure queue memory.

Refs #1.

## Toolchain verification

The original migration used Node 26.13.0 and pnpm 12.16.1. Use the versions pinned in the current checkout for new checks. Run `pnpm install --frozen-lockfile`, then `pnpm test:types`, `pnpm test`, `pnpm lint`, `pnpm format:check`, and `pnpm build`. [Node pin](../.node-version) · [pnpm pin](../package.json) · [Type policy](../docs/type-policy.md)

Temporary Vitest probes for a wrong assertion, a test without assertions and a focused test each exited 1. Six topic-filter tests passed. The type fixtures cover packet narrowing, the 7.1 distributive constraint check and attributed ambient imports. A separate consumer compiles against emitted fixture declarations. The ambient declaration fixture stays outside the published package.

The compiler emits ES2025, and its library types are ES2025 with DOM. The package supports `^24.24.0 || ^26.13.0`. CI runs the test suite on both minimums. Development uses the Node 26 version in `.node-version`. Node 26.13.0 runs all of ES2025, including Set methods, iterator helpers, `Promise.try`, `RegExp.escape`, `Float16Array`, RegExp modifiers, duplicate named groups and JSON modules. The output keeps native class fields, `??=` and numeric separators. See [browser minimums](#browser-minimums) for runtime requirements. The optional `MqttError` fields are declared with `declare`, so an error without a reason code still has no `reasonCode` key. `name` is the first declared field, so an error's own keys keep the order `name`, `code`, `fatal`. The consumer type fixtures and the packed consumer use ES2025 too. ES2026 features stay unused, because Node 26 lacks `Math.sumPrecise`. A WSL source-build sample took 1.67 seconds and 71,592 KiB peak RSS, ending with diagnostics. It is a timing sample of the failing build. Editor integration remains open. The consumer compiler floor is TypeScript 7.0.2, which the packed checks run from the `typescript-stable` alias. [Public client types](../docs/public-types.md)

The legacy AVA integration files still document intended behavior and remain outside the Vitest suite. The initial toolchain migration exposed the inherited client and sequencer errors. The repair adds Vitest regressions for the handshake and QoS 0 path. CI runs the source build as a separate step.

Refs #2.

## Browser minimums

The [browser minimums](../docs/support.md) follow the features in the installed JavaScript. The ES2025 compiler target allows newer features. Two methods determine which browsers can run the client without polyfills. The table gives the first version with each method according to [MDN browser compatibility data](https://github.com/mdn/browser-compat-data) 8.1.14.

| Method | Chrome | Firefox | Safari and iOS Safari |
| --- | ---: | ---: | ---: |
| [`Promise.withResolvers`](https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Promise/withResolvers) | 119 | 121 | 17.4 |
| [`AbortSignal.any`](https://developer.mozilla.org/en-US/docs/Web/API/AbortSignal/any_static) | 116 | 124 | 17.4 |

The check at `159de5e` covered all 58 JavaScript modules reachable from `browser`, `portable`, `codec`, `auth`, `scram`, `delivery` and `request`. For each of those files in the installed tarball, Vite 8.4.6 produced identical JavaScript with `transformWithOxc` targeting `esnext` and targeting `['chrome119', 'firefox124', 'safari17.4']`. A separate review of built-ins and regular expressions found no later requirement. These modules use no iterator helpers, new Set operations, `ArrayBuffer.prototype.transfer`, RegExp modifiers or `v` flag.

[CI](../.github/workflows/ci.yml) runs the browsers that the repository's Playwright version installs. A separate manual run of the [packed checks](../test/packed/browser-build.ts) used the same tarball on Linux. All three engines had both methods before the client loaded.

| Engine | Playwright | Result |
| --- | --- | --- |
| Chromium 119.0.6045.9 | 1.39.0 | All checks passed. |
| Firefox 124.0 | 1.43.1 | All checks passed. |
| WebKit 17.4 | 1.43.1 and 1.44.0 | Both runs timed out in the [stream cancellation experiment](../test/packed/stream-comparison.ts). All other checks passed on 1.43.1 after omitting the `pipe-abort` case. |

On both WebKit builds, aborting `ReadableStream.pipeTo()` also left its promise pending on a page without MQTT code. The package does not call `pipeTo()`. The Safari 17.4 minimum comes from compatibility data. We did not run Safari 17.4 itself.

On an iPhone with iOS 17.1.2, the test page supplied [both polyfills](../docs/support.md#older-browsers) before loading the packed client at `a2786ed`. Safari 17.1 passed the [page lifecycle checks](../docs/page-lifecycle.md). The broker received the first 250 numbered messages from the phone without a gap.

## Workspace install policy

Use the pnpm version pinned in the package manifest. A regular or filtered `pnpm add` saves an exact version. A resolving command may deduplicate compatible versions across workspace importers, including importers outside its filter. Review the entire lockfile diff. Frozen installs keep the committed resolutions and fail when the manifest and lockfile disagree.

The workspace enforces a 1,440-minute release delay when registry metadata includes a publish date. In a controlled registry test, the built-in pnpm default accepted a young release as a fallback and wrote an exclusion. The explicit setting rejected the same release in a noninteractive install. The workspace has no release-age exceptions.

Strict peer checking rejects an incompatible peer. A separate probe with automatic peer installation disabled also rejected a missing peer. This workspace keeps automatic peer installation enabled.

With `autoDedupe` enabled, a filtered add of version 1.1.0 moved an unfiltered importer's compatible 1.0.0 resolution to 1.1.0. With the setting disabled, that importer stayed on 1.0.0. The subsequent frozen lockfile-only install left the lockfile unchanged. Enabling resolution metadata added four lockfile settings and preserved all package resolutions and integrity hashes.

The CI jobs use frozen installs. Run `pnpm dedupe --check` when reviewing dependency updates. The current single-package workspace has no separate CI job that resolves dependencies again.

Refs #51.
