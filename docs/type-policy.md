# Type policy

`pnpm lint:policy` runs the [compiler-backed policy](../lint/typePolicy.ts) without Oxlint. It uses the same syntax parser as the compiler.

Oxlint runs type-aware linting through the Rust `tsrs` backend. `tsrs` and TypeScript are pinned to exact versions, so rerun `pnpm lint` and `pnpm test:types` when either is updated. If `tsrs` is missing, `pnpm lint` fails instead of skipping the type-aware rules. Every type-aware rule registered in the pinned Oxlint, 62 in Oxlint 1.100.0, is an error, including unsafe class instance assignment and unhandled promises. List the installed rules with `pnpm exec oxlint --rules --format json` and inspect the effective config with `pnpm exec oxlint -c oxlint.config.mjs --print-config`. [Oxlint type-aware linting](https://oxc.rs/docs/guide/usage/linter/type-aware.html)

Run `pnpm test:types` or `pnpm lint:declarations` before `pnpm lint` locally. The [CI workflow](../.github/workflows/ci.yml) emits declarations without checking so lint can report its own findings even if the source has a type error.

Syntax validity remains the compiler's responsibility. The policy is not a separate JSDoc validity checker.

## Coverage and remaining work

The policy and Oxlint both cover every maintained source, including `test/types/attributes.d.ts`. No file has a syntax exception.

A clean syntax scan does not prove every inferred or third-party type is safe. Strict compiler checks and unsafe-flow lint rules cover the active checked programs. Issue #50 owns narrower public event and stream boundaries. Issue #57 records the inventory, policy tests and review evidence.

The CLI regressions cover valid and invalid annotations, error severity, failing exit codes, review-discovered inline and braceless cases, and a hidden verification fixture discovered by the default repository scan. Those checks must pass when the pinned compiler is updated, because the policy uses its API.

Negative fixtures live in operating-system temporary directories. The default-discovery regression uses a fresh Git repository with a hidden verification fixture. It checks discovery logic; it does not cover every ignore setting in this checkout. Ordinary repository lint can run while these fixtures exist without scanning their deliberately invalid code.
