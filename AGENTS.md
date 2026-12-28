# TypeScript and lint policy

Preserve promise identity, writable consumer fields and native buffer ownership. Narrow unknown inputs at their boundary.

Use the smallest suppression only when every way to remove it would cost performance or substantially worsen developer experience. Explain the measured cost or what code consumers would need to write instead, and point to the evidence. Casts, non-null assertions, definite assignments and falsely read-only parameters count as suppressions. Do not trade one suppression for another. Negative type tests and `as const` are not suppressions. Writes include direct mutation, passing a parameter to code that writes it, and calls that change its state. Listener registration, settling a promise held elsewhere and opening a byte transport without changing its declared state are not writes.

# Review

Use the owner's configured Git identity. If none is configured or the checkout uses another identity, ask the owner before the first commit. Do not add attribution or session links to pull request prose. Report a service-appended footer separately.

Use the pull request's [model-candidate check](.github/workflows/review-policy.yml) to assess whether a change affects a modeled rule.

A pull request that changes the public API also updates the API docs, such as [public types](docs/public-types.md) and the guide of the feature, and the [playground](playground/README.md).

Write whole sentences and use one name for each thing. Use a colon only before a list or example. Comments explain reasons or constraints the code cannot show.

# Performance

Use `node lint/reviewScope.ts` to find changed files on the message path. Include functions they call per message. If no message-path function changes, or its emitted JavaScript is byte identical, state that in the pull request and do not benchmark. Otherwise report base and branch throughput, p50 and p99 latency and sampled bytes per publish from `test/bench/packed-qos0.ts`, the `test/bench/packed-echo.sh` result and the count of message-path deoptimizations. For affected QoS 1 or QoS 2 code also report throughput, latency and sampled bytes for both levels from `test/bench/packed-qos1-qos2.ts`. See [measurement commands](docs/measurements.md).
