# SDK selection and executable compatibility contract

There is no single best Sentry SDK across languages. Use the official SDK for the
application runtime. Shared Envelope transport does not imply identical payloads,
integrations, default signals or feature coverage.

For the first Oxiscope contract, test all three independently:

| Runtime | Pinned package | Why it matters |
|---|---|---|
| TypeScript / Node.js | `@sentry/node` 11.8.0 | Server errors, exception causes, Node transport and SDK shutdown |
| TypeScript / browser | `@sentry/browser` 11.8.0 | Real Chromium, browser transport, Origin/CORS and browser stack traces |
| Rust | `sentry` 0.49.3 | Rust errors, backtraces, scope, guard/flush lifecycle, reqwest + rustls |

Versions were selected from npm and the crates.io index on 2026-10-15, then locked.
`tests/sdk/typescript/package-lock.json` and `tests/sdk/rust/Cargo.lock` freeze the
full fixture dependency graphs. The Rust fixture has an isolated workspace so the
server does not inherit the SDK or its HTTP/TLS dependencies. Its explicit feature
selection is part of the test claim, not coverage of every Rust SDK feature.

See also the [Verified signal & SDK matrix](../README.md#verified-signal--sdk-matrix).

Current automated cross-language SDK harness (`cargo xtask sdk-harness`) checks
error transport and crash recovery across the pinned packages above using real
HTTP transports (no mocked envelopes): TypeScript runs via tsx; the browser fixture
is bundled with esbuild and executed by Playwright Chromium on a second local
origin. The Node/browser fixtures disable trace sampling because APM transactions,
OTLP (`/v1/traces`, `/v1/logs`), structured log clustering, Release Health sessions,
deployments, and Cron Monitor check-ins are verified separately in Rust integration
tests and `examples/rails-shop` (`sentry-ruby` 5.28.x and 7.x, noting `sentry-sidekiq`
7.x switched its job transaction `op` from `queue.sidekiq` to `queue.process`).
The Rust fixture enables backtraces, contexts, panic integration, reqwest and rustls.

A real observed difference: JavaScript sends breadcrumbs as an array; Rust may
use an object with `values`. Oxiscope preserves the original payload. Assertions
accept both shapes instead of assuming one language's representation.
Rust backtraces may be attached under `threads.values[].stacktrace`; the harness
checks exception-, event- and thread-level stacks. JavaScript default Dedupe can
suppress two exceptions with the same first cause and stack even when the outer
messages differ. Fixtures vary the cause while sharing a custom fingerprint, so
server-side grouping is exercised without disabling client-side deduplication.
A returned event ID alone is never considered delivery evidence.

## One-command run

```sh
cargo xtask sdk-harness --install
```

First run downloads pinned npm dependencies and Chromium, and builds both Rust
executables. Subsequent runs need no `--install`. Requirements: current stable
Rust plus a C compiler and Node.js 22.12+. Linux CI installs Playwright's
system dependencies with `playwright install --with-deps chromium`.

The harness owns a temporary data directory and ephemeral loopback port. It never
contacts Sentry SaaS. It runs:

1. Initialize a local server and verify private reads reject unauthenticated access.
2. Send two errors with a shared custom fingerprint and one message per SDK.
3. Fetch every returned event ID from Oxiscope's HTTP API.
4. Assert SDK version, release, environment, tags, Unicode context, breadcrumbs,
   exception chain and stack trace preservation.
5. Verify each SDK's two errors form one issue with count 2, while its message is separate.
6. Read the same data through JSON CLI and MCP `get_issue_context`.
7. Kill the server without graceful shutdown, restart it, and verify all acknowledged
   events and issue counts remain present.
8. Stop the server and remove temporary data, even on assertion failure.

A machine-readable report is written to `target/sdk-harness.json`. Exit status is
nonzero on failure. `--skip-browser` explicitly records `skipped`. Synthetic tests
cover malformed frames, gzip/deflate, decompression limits, auth conflicts and
binary attachments; they do not substitute for actual SDK coverage.

## Coverage and limitations

Only the pinned SDK/runtime/error scenarios above are claimed. No blanket
"all Sentry SDKs" claim. Add older JS majors, Go, Java and .NET as separate
fixtures. React/Next.js/Bun/Deno need their own runtime/integration checks;
`@sentry/node` passing is not proof they work. SDK package size, framework
instrumentation cost and browser source-map quality need separate evaluation.

The cross-language `sdk-harness` executable does not yet test panic/unhandled-crash
coverage for additional runtimes, offline retry spooling, attachment storage,
source maps, or long soak/power-loss behavior. In the server itself, traces, logs,
sessions, deployments, check-ins, and multi-project routing are implemented and
verified by the workspace test suite; `source_maps`, `replay`, and `attachments`
are counted in `ignored_items`. `/store/` is supported alongside `/envelope/`.

The MCP tests exercise deterministic tool contracts; they do not measure an LLM's
root-cause accuracy or token usage. Those require an agent evaluation dataset.

Run code checks:

```sh
cargo test --locked -p xtask -p oxi-server -p oxi-ingest -p oxi-catalog -p oxi-mcp
cargo clippy --locked -p xtask -p oxi-server -p oxi-ingest -p oxi-catalog -p oxi-mcp --all-targets -- -D warnings
cargo llvm-cov --locked -p oxi-server -p oxi-ingest -p oxi-catalog -p oxi-mcp --summary-only
```

`cargo-llvm-cov` and the Rust `llvm-tools-preview` component are needed for the last
command. Coverage applies to the POC crates, not the unused historical analytics
scaffolding. Real SDK harness assertions run separately from Rust unit coverage.

References:

- [Sentry Envelope specification](https://develop.sentry.dev/sdk/envelopes/)
- [Sentry Rust SDK and features](https://docs.rs/sentry/0.49.3/sentry/)
- [JavaScript SDK migration notes](https://github.com/getsentry/sentry-javascript/blob/develop/MIGRATION.md)

## Retained local result

[`tests/sdk/results/macos-arm64.json`](../tests/sdk/results/macos-arm64.json) records
the three passing SDK runs on macOS arm64, including 9 persisted events and
process-crash recovery. This is functional compatibility evidence, not a load test.

Local Rust validation (2026-10-15): 37 POC tests passed; POC line coverage **98.34%**
(1840/1871 lines), region coverage 96.02%. This is cargo-llvm-cov's source report,
including inline test blocks; it is not branch coverage or a statement that all
failure modes are tested. CI requires at least 90% line coverage. See the retained
[coverage summary](../tests/sdk/results/coverage-macos-arm64.txt).

Combined validation: all 51 tests passed (37 POC tests plus fourteen `xtask` tests).
Tooling tests cover SDK event validation, failure reporting, archive formats,
checksums, invalid inputs, benchmark percentiles, CPU timer resolution and storage
accounting. The coverage percentage above excludes `xtask`.

## Failure-scenario evidence

The harness also verifies three crash events after the SDK processes exit with
nonzero status: Node uncaught exception, Node unhandled rejection with explicitly
configured **strict** handling, and Rust **unwind** panic with guard-drop flushing.
Each must retain its event ID, scenario tag, SDK version, stack and unhandled
mechanism. This does not cover Rust abort, SIGKILL, or arbitrary runtime crashes.

A separate local endpoint exercises the real Node default transport: connection
disconnect and HTTP 429 with `Retry-After: 60`. No immediate retry was observed in
the additional 300 ms observation window after disconnect; the SDK suppresses a
subsequent event within the rate-limit window. `flush` completed in these cases
without successful delivery. Flush completion must not be interpreted as a
server persistence acknowledgment. The JSON report records these observations
separately from successful ingestion. Rust and browser transport-failure behavior,
delayed retries and offline queues remain unverified.

Durable-inbox validation additionally covers schema migration, group commit failure,
indexing rollback/recovery, canceled receipt waits, bounded replay, queue capacity
and pending-event visibility through HTTP/CLI/MCP. Real SDK checks wait for queue
drain before asserting indexed queries. Burst/crash evidence and its scope are
documented in the README; no claim is made that SDKs retain rejected events.
