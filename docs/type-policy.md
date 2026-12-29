# Type policy

`pnpm lint:policy` runs the [compiler-backed policy](../lint/typePolicy.ts) without Oxlint. It uses the same syntax parser as the compiler.

Oxlint runs type-aware linting through the Rust `tsrs` backend. `tsrs` and TypeScript are pinned to exact versions, so rerun `pnpm lint` and `pnpm test:types` when either is updated. If `tsrs` is missing, `pnpm lint` fails instead of skipping the type-aware rules. Every type-aware rule registered in the pinned Oxlint, 62 in Oxlint 1.100.0, is an error, including unsafe class instance assignment and unhandled promises. List the installed rules with `pnpm exec oxlint --rules --format json` and inspect the effective config with `pnpm exec oxlint -c oxlint.config.mjs --print-config`. [Oxlint type-aware linting](https://oxc.rs/docs/guide/usage/linter/type-aware.html)

Run `pnpm test:types` or `pnpm lint:declarations` before `pnpm lint` locally. The [CI workflow](../.github/workflows/ci.yml) emits declarations without checking so lint can report its own findings even if the source has a type error.

Syntax validity remains the compiler's responsibility. The policy is not a separate JSDoc validity checker.

## Read-only parameters

`typescript/prefer-readonly-parameter-types` asks for a read-only type on every parameter. [The configuration](../oxlint.config.mjs) skips two groups, because a read-only type would be false or would only repeat what the code already says.

- A callback parameter without a type of its own takes the type of the function that calls it. The rule checks that type where it is declared.
- The listed types stand for something that the function writes, ends or hands on as writable. They are sockets, streams and transports, the packets, and the message types whose bytes belong to the application.

The rule no longer reports a parameter of a listed type that the function only reads. Write `Readonly<…>` there where it helps the reader. Every other parameter still needs a read-only type or an exception with a reason. `test/types/mutable-contracts.ts` and `test/types/public-client-types.ts` check that the public types stay writable.

Add a type to the list only when a read-only version would be false in most functions that take it.

## Coverage and remaining work

The policy and Oxlint both cover every maintained source, including `test/types/attributes.d.ts`. No file has a syntax exception.

A clean syntax scan does not prove every inferred or third-party type is safe. Strict compiler checks and unsafe-flow lint rules cover the active checked programs. Issue #50 owns narrower public event and stream boundaries. Issue #57 records the inventory, policy tests and review evidence.

The CLI regressions cover valid and invalid annotations, error severity, failing exit codes, review-discovered inline and braceless cases, and a hidden verification fixture discovered by the default repository scan. Those checks must pass when the pinned compiler is updated, because the policy uses its API.

Negative fixtures live in operating-system temporary directories. The default-discovery regression uses a fresh Git repository with a hidden verification fixture. It checks discovery logic; it does not cover every ignore setting in this checkout. Ordinary repository lint can run while these fixtures exist without scanning their deliberately invalid code.
