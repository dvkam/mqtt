# Contributing

Use this fork's [issues](https://github.com/dvkam/mqtt/issues) to report bugs and discuss changes. State the runtime, transport, broker, package commit and reproduction steps. Remove credentials and private payloads from reports and traces. Report a security problem [privately](SECURITY.md) and not in an issue.

The supported MQTT 5 features are described in the [README](../README.md), [browser guide](../docs/browser-client.md) and [codec guide](../docs/codec.md). Link the owning issue before broadening a public contract. Record a decision that changes the public API or the package layout at the top of [design-decisions.md](../engineering/design-decisions.md), with the options that you weighed. The guides in `docs` are for people who use the package. Put test descriptions, model notes, experiments and the history of a change into [engineering](../engineering/README.md).

## Setup and checks

Use the Node version in [.node-version](../.node-version) and the pnpm version in [package.json](../package.json). Keep direct dependency versions fixed and preserve the lockfile. Use the workspace release-age policy rather than adding exceptions for a routine update.

```sh
pnpm install --frozen-lockfile
pnpm test
pnpm test:types
pnpm lint
pnpm format:check
pnpm build
```

Add a regression that fails for the reported behavior before fixing a bug. Check the failure reason and process exit code. Tests should inspect observable protocol, lifecycle or public API behavior rather than copy an implementation. For a public API change, review and update the [public API record](../docs/public-types.md#public-api-freeze). Write a comment in `src` above each public export, each overload and each public field, because an editor shows it to the people who use the package. `pnpm test:types` lists the ones without a comment. It also compiles each `ts` example of the README and the guides. An example has to import what it uses from the package. [context.d.ts](../test/types/examples/context.d.ts) lists the few names it may use without a declaration. Add a new guide to [llms.txt](../llms.txt). For type changes, include valid and invalid consumers and verify contextual inference.

Use descriptive local, callback and type-parameter names. Preserve MQTT wire fields and external API names. See [AGENTS.md](../AGENTS.md) for when a suppression is justified and the [type policy](../docs/type-policy.md) for the compiler-backed checks.

## Integration and review

Use scripted peers for exact packet assertions and deliberate faults. Use the packed Mosquitto checks for an independent broker exchange. A source build alone does not prove the installed package works.

Keep commits focused. Put tests and remaining limits under Evidence. Run separate standards and specification reviews, challenge the conclusions, address findings and rerun affected checks. Report unavailable checks and review limitations.

Check a change to `watchPageLifecycle` on a phone with the [manual steps](../test/packed/page-lifecycle-manual.md). Changes to package exports or dependencies also need a packed consumer check. Browser changes need evidence that Node-only dependencies stay out of the browser graph. Record repeatable performance measurements before claiming an improvement.

Compare installed baseline and candidate packages with the same workload, as [Packed echo and V8 profiles](../docs/measurements.md#packed-echo-and-v8-profiles) describes. Add a browser or burst workload when it exercises the change more directly. Run CPU, allocation and deoptimization diagnostics separately from timings. Track profiling and measured bottlenecks under [#178](https://github.com/dvkam/mqtt/issues/178).

## Releases and governance

Add an entry to [CHANGELOG.md](../CHANGELOG.md) under "Unreleased" when an application can notice your change. If the changelog has no such section, add it above the newest version. Update [the supported platforms](../docs/support.md) when CI starts or stops checking a version. CI runs `npm publish --dry-run` on the tarball of each change.

The package is called `durable-mqtt`. [Releasing the package](../docs/releasing.md) describes how a version gets to npm. The tarball artifact of a CI run is for tests and is not an npm release.

The project has no code of conduct yet. The inherited one named a contact of another project, so nobody here would have received a report. A new one follows once a contact address exists.
