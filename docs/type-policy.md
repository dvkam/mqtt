# Type policy

`pnpm lint:policy` runs the [compiler-backed policy](../lint/typePolicy.ts) without Oxlint. It uses the same syntax parser as the compiler.

Oxlint runs type-aware linting through the Rust `tsrs` backend. `tsrs` is a prerelease, pinned to an exact version like the TypeScript beta, so rerun `pnpm lint` and `pnpm test:types` when either is updated. If `tsrs` is missing, `pnpm lint` fails instead of skipping the type-aware rules. Every type-aware rule registered in the pinned Oxlint, 62 in Oxlint 1.95.0, is an error, including unsafe class instance assignment and unhandled promises. List the installed rules with `pnpm exec oxlint --rules --format json` and inspect the effective config with `pnpm exec oxlint -c oxlint.config.mjs --print-config`. [Oxlint type-aware linting](https://oxc.rs/docs/guide/usage/linter/type-aware.html)

Run `pnpm test:types` or `pnpm lint:declarations` before `pnpm lint` locally. The [CI workflow](../.github/workflows/ci.yml) emits declarations without checking so lint can report its own findings even if the source has a type error.

Syntax validity remains the compiler's responsibility. The policy is not a separate JSDoc validity checker.

## Coverage and remaining work

The policy includes `test/types/attributes.d.ts`, which the current Oxlint parser cannot read. That fixture retains its narrow Oxlint exclusion, while the compiler-backed policy checks it without a syntax exception.

A clean syntax scan does not prove every inferred or third-party type is safe. Strict compiler checks and unsafe-flow lint rules cover the active checked programs. Issue #50 owns narrower public event and stream boundaries. Issue #57 records the inventory, policy tests and review evidence.

The CLI regressions cover valid and invalid annotations, error severity, failing exit codes, review-discovered inline and braceless cases, and a hidden verification fixture discovered by the default repository scan. The pinned compiler API is a beta dependency, so those executable checks must pass when it is updated.

Negative fixtures live in operating-system temporary directories. The default-discovery regression uses a fresh Git repository with a hidden verification fixture. It checks discovery logic; it does not cover every ignore setting in this checkout. Ordinary repository lint can run while these fixtures exist without scanning their deliberately invalid code.
