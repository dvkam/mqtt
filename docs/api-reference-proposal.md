# Proposal: an API reference built on the TypeScript 7.1 API

Status: draft for discussion. Nothing in this proposal is built yet.

## Issues

[#22](https://github.com/dvkam/mqtt/issues/22) owns this work. The first acceptance box, the content of the guides, is separate work. The table shows how the proposal addresses the other three.

| Box of #22 | Where this proposal meets it |
| --- | --- |
| 2. Type-check runnable snippets against the packed package, link each public export to its reference, flag documented APIs that the package does not export | Design items 2, 5 and 6 |
| 3. The static site and the plain-text index are built from the same versioned source | Design items 2, 3 and 4 |
| 4. Consider a content mapper only if a format needs a typed module view and the loader can match it | The rule below |

**The rule for content mappers.** Box 4 guards against one failure. A mapper gives TypeScript a typed view of a file that code imports, and the Vite or runtime loader then produces something else, so the types lie. That failure needs an import. No code imports a guide. The Markdown mapper in this proposal is therefore check-only: `tsc` reads the guides through it with `noEmit`, nothing is emitted, and no module resolves to a `.md` file. The condition of box 4 stays in force for every format that code imports, which is the `.mqtttrace` experiment of [#26](https://github.com/dvkam/mqtt/issues/26). #26 can reuse the mapper mechanics and the external-code opt-in described here.

The owner's instruction in the working session on 26 November 2026 was to use a Markdown content mapper now, with the 7.1 beta, without waiting for the final release. A wording for box 4 that holds both the instruction and the guard is "Use a content mapper freely for inputs that are only checked, such as the guides. For a format that code imports, use one only if the Vite or runtime loader produces the same module."

The owner's comment on #22 of 23 November 2026 links this work to [#179](https://github.com/dvkam/mqtt/issues/179) and [#21](https://github.com/dvkam/mqtt/issues/21). The #179 walkthrough compares the documented exports and examples with the packed declarations, which is the check in design item 5. When the playground components of #21 land, the same generator reads their declarations and the same mapper checks their usage examples.

## Problem

The repository has hand-written guides but no generated API reference. TypeDoc 0.28.20 supports TypeScript through 6.0, and API Extractor 7.60.2 depends on TypeScript 6.0.3. TypeScript 7 does not provide the legacy compiler API they use. Waiting for them would block the reference for an unknown time. Pinning TypeScript 6 next to 7 would add a second compiler to keep in sync.

## Proposal

Build a small generator in the repository on the API in TypeScript 7.1. It reads the declarations of the public entry points with their doc comments and writes the reference from them. Content mappers are also new in 7.1. TypeScript ships no mapper for Markdown, so this repository adds one, and `tsc` then type-checks the code in the guides. Both work with the pinned beta and with the release candidate.

The API is split into entry points. `typescript/sync` is a synchronous client with the program and checker APIs. `typescript/fs` builds full and layered in-memory file systems. `typescript/ast` has the node types and enums. API, snapshot and program objects hold memory on the Go side of the compiler, so the generator disposes them with `using`.

The repository still pins `typescript@7.1.0-beta`, which npm published on 20 October 2026. npm published [`7.1.1-rc`](https://devblogs.microsoft.com/typescript/announcing-typescript-7-1-rc/) on 4 December 2026. As of 5 December 2026, npm tags it as `rc`, lists no stable 7.1 release and still tags `7.0.2` as `latest`. This proposal does not change the repository's pin.

## What a prototype showed

Equivalent prototype scripts ran on 5 December 2026 against two snapshots of `main`, 8398718 and 85fcce5, with the pinned `typescript@7.1.0-beta`. Each had its own scratch project with a fresh tarball built and packed from that commit, so `mqtt` resolved to the packed declarations. The same scripts also ran on the current tarball with `typescript@7.1.1-rc`. The scripts are not part of this proposal.

**Reading the API.**

- The script reads the entry points from `exports` in the tarball's `package.json` and opens the declaration file of each one in a program made with `api.createSnapshot({ createPrograms: [...] })`. A project of the repository opens the same way with `openProjects: ['tsconfig.json']`, and `project.checker` and `project.program` then give the checker and the program.
- `checker.getExportsOfModule(checker.getSymbolOfNode(sourceFile))` lists the exports of an entry, and `checker.getAliasedSymbol` resolves re-exports.
- `symbol.getDocumentationComment(checker)` and `symbol.getJsDocTags(checker)` return the doc comment and its tags.
- `checker.getDeclaredTypeOfSymbol`, `checker.getTypeOfSymbol`, `symbol.getMembers()` and `checker.typeToString` give interface members and printed types. `PublishProperties`, for example, came back with each property, its type and its doc comment.
- Several entry points export the same declaration. The script counts each export in each entry point, then counts the declarations once by their resolved declaration locations.

Both snapshots export `mqtt`, `mqtt/browser`, `mqtt/portable`, `mqtt/codec`, `mqtt/ws` and `mqtt/websocket`.

| Measurement | 8398718, beta | 85fcce5, beta | 85fcce5, RC |
| --- | --- | --- | --- |
| Entry points in `exports` | 6 | 6 | 6 |
| Exports listed across the entry points | 140 | 148 | 148 |
| Exported declarations | 65 | 69 | 69 |
| Declarations with a doc comment | 33 | 39 | 39 |
| Declarations without one | 32 | 30 | 30 |
| Interface members without a doc comment | 56 of 138 | 54 of 140 | 54 of 140 |
| Time to read the API, three runs | 118 to 122 ms | 123 to 128 ms | 133 to 151 ms |

The first version of this proposal reported 103 exports, 33 with a doc comment, at 4904bec. It counted an export once for each of five entry points and left out `mqtt/websocket`. Counted as declarations over all six entry points, that commit had 51, of which 17 had a doc comment.

**Checking the examples in the guides.**

- The mapper turned each fenced `ts` block into its own TypeScript input. The scratch project used `"type": "module"` so that examples can use top-level `await`. Its `tsconfig.json` included `README.md`, `docs/*.md` and `docs/recipes/*.md` and listed the mapper under `contentMappers`.
- The mapper reports errors at their Markdown lines and columns, for example `docs/publishing.md(35,13): error TS7006: Parameter 'message' implicitly has an 'any' type.`
- On 85fcce5, 26 errors come from fragments in `docs/*.md` that omit declarations or imports. The other error is in `docs/recipes/using-logs-to-debug.md`, which imports `pino`, a package the scratch project did not have. The TypeScript block in `README.md` has no error.
- The no-mapper script added the blocks from `docs/*.md` as in-memory files with `createFileSystemLayer` and checked them in one program in the same packed project. Its diagnostics matched the mapper's for those files by Markdown location and error code.
- Without `--runExternalCode`, both compiler versions report `error TS18068: Content mappers require the '--runExternalCode' command line flag to be enabled.` They also report TS18003 because the project has no non-Markdown inputs.

| Measurement | 8398718, beta | 85fcce5, beta | 85fcce5, RC |
| --- | --- | --- | --- |
| TypeScript blocks in `README.md`, `docs/*.md` and `docs/recipes/*.md` | 20 (1, 17, 2) | 22 (1, 19, 2) | 22 (1, 19, 2) |
| Mapper errors | 21 | 27 | 27 |
| Time of `tsc -p . --runExternalCode`, five runs | 0.56 to 0.81 s | 0.56 to 0.64 s | 0.39 to 0.41 s |
| No-mapper errors, `docs/*.md` only | 20 | 26 | 26 |
| No-mapper check time, three runs | 200 to 246 ms | 141 to 148 ms | 131 to 143 ms |

The timings describe these runs, not a compiler or library speed comparison. The mapper times include CLI startup, while the in-memory script times start after Node loads its imports. The original in-memory prototype ran inside the repository, not in the packed project, so its timings are not directly comparable.

**A stale build.** Run inside the repository, an import of `mqtt` in a guide resolves through the package's own name to `dist/`. During the review of this proposal, `dist/` came from an earlier commit and lacked `resetSession`. The check ran against it and gave no sign that the declarations were old. The check must therefore run against the tarball that the same CI run packed.

## Design

1. **Source of truth.** The reference comes from the TSDoc comments on the public declarations in `src`: a summary sentence, `@param`, `@returns`, `@throws {MqttError}` with the code, `@defaultValue` and `@example`. The guides keep the explanations, and the reference keeps the contract.
2. **Model.** The generator reads the entry points from `exports` in `package.json` and the declaration files of the packed tarball. It writes `docs/api/model.json`, with one entry per declaration: the entry points that export it, name, kind, printed type, members, doc comment, tags and source location. A pull request that changes the public API also changes the model, so the change is visible in review.
3. **Pages.** The owner wants fewer Markdown files. The reference therefore adds no checked-in page per entry point. The VitePress site that #22 asks for renders the pages from the model when it builds. If the reference must also read on GitHub, the generator writes one file, `docs/api.md`.
4. **Agent index.** The generator writes the small plain-text index that #22 asks for from the same model: one line per declaration with its entry points, kind, summary sentence and link. The site and the index come from one model in one run, and the drift check in item 6 covers both.
5. **Examples.** One extractor module finds the fenced blocks and their positions. Its content mapper serves `tsc`, so an error shows at its line in the Markdown file. Its in-memory front end adds each block with `createFileSystemLayer` and does not need the external-code opt-in. CI gates on the mapper. If the mapper protocol changes, the in-memory front end can take over after it checks the same input set and expected diagnostics. The prototype compared the two only for TypeScript blocks in `docs/*.md`.
   - The check runs with a separate tsconfig in the project of the [packed-consumer CI job](../.github/workflows/ci.yml), which already installs the tarball into a clean directory and uses [fixtures under `test/packed`](../test/packed/). CI copies `README.md`, `docs/*.md` and `docs/recipes/*.md` there, installs the mapper package from this repository and runs `tsc -p tsconfig.examples.json --runExternalCode`. Imports of `mqtt` then resolve to the packed package, as #22 asks, and an import of a name that the package does not export is an error.
   - `contentMappers` appears only in the tsconfig of that check. The tsconfig that builds the package lists no mapper and runs without `--runExternalCode`, so building and packing execute no external code.
   - A shared preamble declares the names the fragments use, such as `session: ClientSession` and `client: ClientFactory`, so a fragment stays short and still type-checks.
   - A block that should not compile carries a marker, and the mapper turns it into an expected diagnostic. This is the failing usage fixture that the owner's comment on #22 asks for.
   - The project installs the packages that a recipe imports, such as `pino`, so the checker sees their real types.
   - The mapper also checked the two `js` blocks, in `README.md` and `docs/measurements.md`, with `.js` output and `allowJs` and `checkJs` enabled. Both compiler versions reported five additional errors, two for `receive` in the README and three for the widened `packet.cmd` type in the measurements guide.
   - A mapper cannot take `@example` blocks from doc comments, because `.ts` is a reserved extension that no mapper may claim. The generator extracts those blocks and checks them through the in-memory front end. `src` has no `@example` block today.
   - The announcement says that in VS Code content mappers need workspace trust and the content mapper permission, and that the setting `js/ts.contentMappers.enabled` turns them off. The prototype did not test the editor.
6. **Checks in CI.** CI runs three checks:
   - Every exported declaration and member has a doc comment. This check starts as a report, then fails CI once the existing gaps are filled.
   - The checked-in model, and `docs/api.md` if it exists, match the declarations. `docs:api --check` fails when they differ, when a public export lacks a reference link, or when an explicit API reference in the guides names an export not in the model.
   - The example check of item 5 passes, with errors reported at their Markdown lines.
7. **Size.** The tooling is a few hundred lines under `lint/` or a new `docs/tooling/`, with no new dependency. It uses the TypeScript package the repository already pins, and it follows the repository's lint and type policy.

## Content mappers

The protocol is in [`tsc/internal/contentmapper/protocol_generated.go`](https://github.com/microsoft/TypeScript/blob/75280642094620aaa7fa01077be1f456d0178655/tsc/internal/contentmapper/protocol_generated.go) and [`packages/typescript/schemas/contentmapper.schema.json`](https://github.com/microsoft/TypeScript/blob/75280642094620aaa7fa01077be1f456d0178655/packages/typescript/schemas/contentmapper.schema.json) at the source commit for `7.1.1-rc`. The RC also ships the schema as `typescript/schemas/contentmapper.schema.json`.

- **Declaring a mapper.** A project lists it in `tsconfig.json` under `contentMappers`, with a package name, extensions and options. The compiler resolves the package from the project, and its `package.json` declares `"typescript": { "contentMapper": { "exec": ["node", "./mapper.mjs"], "extensions": [".md"] } }`. `tsc` runs it only with `--runExternalCode`. A mapper cannot claim an extension that TypeScript handles itself, such as `.ts`, `.js` or `.json`.
- **Talking to it.** The compiler spawns `exec` with the package directory as its working directory and talks JSON-RPC over its stdin and stdout, with LSP-style `Content-Length` framing. One process serves every project that uses the same mapper name and version.
- **Requests.** `initialize` picks UTF-8 or UTF-16 positions and a diagnostic prefix. `openProject` receives the mapper options and the effective compiler options. `transform` receives a file name and its text and returns the virtual text, its extension and span map segments `[virtualStart, virtualLength, originalStart, originalLength, kind]`, with an optional sixth element for features. The kind is verbatim, atom or alias. `closeProject` releases a project.
- **Results.** A transform result can also carry mapper diagnostics in original coordinates, diagnostic directives that ignore or expect an error in a range, and supplemental inputs. The prototype used one supplemental input per code block, so blocks that declare the same names do not collide.

The announcement lists mappers that were prototyped or implemented for Astro, CSS Modules, Ember, MDX, Svelte and Vue, and an example mapper for HTML files. It names none for plain Markdown.

## Risks

- The API is in prerelease until 7.1 is final. A rename would break the generator but not the library. Pinning the exact version and keeping the generator small limits the cost.
- `typeToString` prints types as the checker sees them, for example `Uint8Array<ArrayBufferLike>`. The pages may need a few printing rules.
- A content mapper runs external code, so CI must opt in with `--runExternalCode`, and editors need workspace trust. The mapper is code in this repository, so the opt-in covers only our own script. #26 asks to document that opt-in and to keep it out of the package build, and the example check does both, because it runs after the build in its own project.
- The mapper protocol may change before 7.1 is final. The example check fails when the compiler no longer accepts the mapper's answers. The in-memory front end of design item 5 provides a fallback once it covers the same checks.

## Steps

1. Add the generator and `docs/api/model.json`, and report doc comment coverage in CI without failing.
2. Add the Markdown content mapper, the preamble and the example check in the packed-consumer job, and address the reported diagnostics.
3. Write the missing doc comments, one entry point at a time, then make the coverage check fail CI.
4. Write the agent index and the drift check, and render the pages in the VitePress site of #22.
