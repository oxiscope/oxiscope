# Allocation and performance baseline

The follow-up [SQLite commit/checkpoint experiment](sqlite-checkpoint-profiling.md)
adds constrained Linux measurements and per-batch attribution without changing
the production checkpoint policy.

The [indexing byte-budget experiment](sqlite-index-budget.md) compares real HTTP
ACK latency, backlog, recovery and memory on a constrained Linux guest.
The [catch-up scheduling follow-up](sqlite-index-catch-up.md) measures the
throughput and latency tradeoff of skipping delays while indexing makes progress.
The [continuous phased-load experiment](phased-capacity.md) adds rate sweeps and
burst/recovery observations, with explicit per-phase accounting.

The first profiling pass measures the existing ingestion architecture before
changing production behavior. Keep SQLite WAL and `synchronous=FULL`: a faster
acknowledgment that weakens persistence is a different contract.

## Reproduce

```sh
cargo run --release --locked -p oxi-catalog --example allocation_profile -- allocation 256 > target/allocation.json
cargo run --release --locked -p oxi-catalog --example allocation_profile -- timing 256 > target/timing.json
cargo xtask check
```

Repeat timing mode separately from compilation and other benchmark processes.
`cargo xtask check` includes the example's accounting and persistence tests.
The profiler only exists in a development example; it does not replace the
production server allocator. It also records SQLite's own absolute native memory
usage/highwater, separately from Rust counters. These are requested sizes, not RSS.

## Local baseline: macOS arm64

[Raw reports](../tests/profiling/results/macos-arm64/) were captured on macOS
26.6.2 / APFS on an Apple M2 Max (12 logical CPUs, 32 GiB RAM), using Rust 1.98.1
and the release profile. Production code is revision `8f6f707`;
the profiler is `6dd186d`. No CPU or RAM limit was applied. Fixture events contain
two stack frames, two breadcrumbs, tags, and deterministic padding; there is one
issue. These are synthetic events, not a representative distribution of all SDK
traffic. Each phase processes 256 events. Times below are medians of three
separate runs' mean time/event, **not request latency percentiles**.

| Phase | 1 KiB event | 10 KiB event | 64 KiB event |
| --- | ---: | ---: | ---: |
| Identity decode | 3.34 µs | 4.31 µs | 15.71 µs |
| Gzip decode | 9.47 µs | 36.88 µs | 278.90 µs |
| Serialize only to measure size | 1.76 µs | 4.91 µs | 22.29 µs |
| Durable enqueue, group 1 | 87.63 µs | 96.84 µs | 249.01 µs |
| Durable enqueue, group 64 | 11.87 µs | 35.23 µs | 230.69 µs |
| Index drain, group 1 | 103.44 µs | 136.09 µs | 260.03 µs |
| Index drain, group 64 | 23.75 µs | 56.24 µs | 205.57 µs |

Allocation mode independently measured the following **cumulative requested
bytes per event**, including full new sizes of reallocations. They are not bytes
simultaneously resident or bytes physically copied:

| Phase | 1 KiB event | 10 KiB event | 64 KiB event |
| --- | ---: | ---: | ---: |
| Identity decode | 12,375 | 50,263 | 334,935 |
| Gzip decode | 88,631 | 126,519 | 411,191 |
| Serialize only to measure size | 2,040 | 31,325 | 197,213 |
| Durable enqueue, group 1 | 2,836 | 32,121 | 198,009 |
| Index drain, group 1 | 11,062 | 29,494 | 140,086 |

Identity decode uses 72 allocation calls plus 6–12 reallocations per event in
these fixtures. Index drain uses 119 allocation calls plus 12 reallocations.
Even the 1 KiB event's identity decode has a 10,343-byte maximum positive live
delta above call entry: object structure matters in addition to payload size.
The 64 KiB size-only serialization reaches a 130,798-byte positive live delta,
then discards the output. Removing that pass is a concrete target; its 22.29 µs
cost is not an end-to-end speedup prediction. SQLite native highwater reaches
approximately 5.2 MiB in the 64 KiB/group-1 fresh enqueue phase, outside Rust counts.

The full HTTP benchmark used simple padded events, so its payload shape differs
from the phase probe. Each row below is one short run; baseline then stress share
the same database. RSS is sampled every approximately 100 ms and can miss peaks.

| Padding | Concurrency | ACKs / errors | ACK/s | ACK p99 | Sampled server RSS peak |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 KiB | 8 | 30,000 / 0 | 2,657 | 4.66 ms | 14.6 MiB |
| 1 KiB | 64 | 30,000 / 0 | 15,426 | 7.99 ms | 22.5 MiB |
| 64 KiB | 8 | 6,000 / 0 | 1,492 | 10.36 ms | 22.0 MiB |
| 64 KiB | 64 | 6,000 / 0 | 2,446 | 29.99 ms | 60.8 MiB |

Reproduce with `cargo xtask benchmark --requests 30000 --concurrency 8
--overload-concurrency 64 --payload-bytes 1024`; use 6000 requests and 65536 padding
for the larger workload. Durations range from 1.94 to 11.29 seconds. These runs
confirm functioning receipt under these loads, not sustained capacity, crash
recovery, a memory bound, or an optimization's improvement.

## What the measurements mean

- Rust allocator counters measure requested allocation sizes, not allocator
  metadata, fragmentation, resident pages, or SQLite's C allocations.
- Cumulative allocated bytes measure churn; peak live requested bytes measure
  temporary retention. Neither is interchangeable with process RSS.
- Stage timings exclude fixture generation and HTTP scheduling. They cannot be
  added together to predict network throughput or tail latency.
- The HTTP benchmark measures the deployed binary, including asynchronous
  admission, group commits, and concurrent indexing. Its client shares the host;
  its closed-loop throughput is not a sustainable open-loop capacity guarantee.
- Local APFS results and Linux guest ext4 results are separate deployment targets.
  Filesystem sync latency, CPU, memory limits, and storage caching matter.

## Baseline ownership and allocation path

1. HTTP admission permits 128 requests. Each request can retain a wire body up to
   1 MiB while waiting for one of eight decode slots.
2. Decode reads into a new `Vec`, including identity encoding, then builds a
   `serde_json::Value` tree. Decompression is bounded at 8 MiB; event payloads are
   bounded at 256 KiB.
3. Inbox admission serializes each event to calculate its byte charge, drops that
   string, then retains the original `Value` tree in the queue.
4. The writer normalizes IDs and serializes the event again for a durable inbox
   transaction. It batches up to 64 requests and acknowledges after commit.
5. The same writer indexes up to 256 events / approximately 4 MiB per batch. It
   reads owned payload strings, parses them into `Value`, computes grouping, and
   updates events/issues before deleting inbox rows.

The 16 MiB queue semaphore accounts for serialized payload bytes **after decode**.
It is not a process memory bound. Object-heavy JSON, concurrent request bodies,
SQLite, and indexing buffers must be included in any deployment memory budget.

## Evidence from the existing Linux guest experiment

The [reverse-order proxy resource report](../tests/capacity/results/firecracker-linux-x86_64/proxy-reverse/summary.json)
contains direct-HTTP observations from a 1 vCPU / 256 MiB guest:

| Offered rate | ACKs | Server CPU, one core | Guest I/O wait | ACK p99 | Guest block writes / ACK |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1,000/s | 14,780 | 12.94% | 62.87% | 149.1 ms | 12,630 bytes |
| 5,000/s | 74,952 | 54.80% | 30.48% | 20.2 ms | 6,986 bytes |

These snapshot brackets include drain and verification. Block writes include
filesystem/WAL work and are not physical SSD writes. Client schedule misses remain
part of those runs. The figures support investigating commit batching and write
amplification; they do not establish allocation as the cause of latency or prove
that increasing load improves latency generally.

## Next controlled experiments

1. Identity-body copying and temporary size-only payload allocations have now
   been removed; see the [first optimization comparison](#first-optimization-comparison).
2. Evaluate retaining serialized payloads across queue admission/persistence to
   avoid the remaining second JSON traversal; preserve normalized IDs,
   whole-envelope rejection, and duplicate semantics.
3. Prepared-statement reuse is measured below. Next, isolate commit/index batch
   sizes with FULL sync, holding database state, issue cardinality, and deployment
   target constant. Include ACK p99 and queue recovery, not just average throughput.
4. Reduce fingerprint temporary trees only with grouping-identity regression tests.
5. Stress many-small-field JSON and compressed envelopes under constrained memory.
   Evaluate admission by bytes before decode; observed low RSS on padded events
   cannot establish a hard memory ceiling.

Repeat timing comparisons and alternate baseline/candidate order. Profile Linux
CPU stacks and SQLite sync/checkpoint activity before attributing remaining cost
to the allocator or changing the storage architecture.

## First optimization comparison

Changes `f3fcb76` and `05abf1e` parse identity envelopes directly from borrowed
input and use a counting writer for the inbox's serialized-byte charge. The writer
uses the same serde_json encoding with checked arithmetic; it traverses JSON but
does not materialize a string. Compressed decoding, admission limits, group
commit policy, event normalization, deduplication, and WAL FULL remain unchanged.

[Raw comparison reports](../tests/profiling/results/macos-arm64/ingest-allocation/)
use the same hardware, toolchain, release profile, fixtures, and 256 events/phase
as the original baseline. The preserved baseline profiler executable predates
these changes (profiler `6dd186d`, production `8f6f707`). Timing order was baseline,
candidate, candidate, baseline, baseline, candidate. No builds or other benchmark
processes ran concurrently. The table compares medians of three mean-time/event
measurements, not end-to-end request percentiles.

| Phase / event size | Baseline | Candidate | Cumulative requested allocation bytes/event, before → after |
| --- | ---: | ---: | ---: |
| Identity decode / 1 KiB | 2.99 µs | 2.69 µs | 12,375 → 8,295 |
| Identity decode / 10 KiB | 4.56 µs | 3.62 µs | 50,263 → 17,511 |
| Identity decode / 64 KiB | 15.42 µs | 11.39 µs | 334,935 → 72,807 |
| Size accounting / 1 KiB | 1.78 µs | 0.49 µs | 2,040 → 0 |
| Size accounting / 10 KiB | 4.81 µs | 4.09 µs | 31,325 → 0 |
| Size accounting / 64 KiB | 22.35 µs | 24.73 µs | 197,213 → 0 |

The 64 KiB counting path is approximately 11% slower in this fixture despite
eliminating allocation. We retain the change for its bounded temporary-memory
benefit; it is not a universal CPU improvement. Identity decoding removes two
allocation calls and all 6–12 body-buffer reallocations per event in these
fixtures. Its 64 KiB maximum positive live delta drops from 203,879 to 72,807
bytes; counting's delta drops from 130,798 to zero. These are scoped Rust allocator
observations, not process memory guarantees.

The updated HTTP benchmark again acknowledged all 72,000 submitted requests:

| Padding | Concurrency | ACK/s | ACK p99 | Sampled server RSS peak |
| --- | ---: | ---: | ---: | ---: |
| 1 KiB | 8 | 2,654 | 4.57 ms | 14.3 MiB |
| 1 KiB | 64 | 15,598 | 7.38 ms | 22.0 MiB |
| 64 KiB | 8 | 1,515 | 10.08 ms | 21.9 MiB |
| 64 KiB | 64 | 2,419 | 33.38 ms | 58.4 MiB |

Those are single short candidate runs compared with the earlier HTTP baseline,
not alternating repeated HTTP experiments. Throughput remains similar; the
64 KiB stress p99 is higher in this run. We do not claim an end-to-end throughput
or tail-latency gain from these data. Constrained Linux memory and sustained-load
validation remain separate followups.

Regression checks cover exact wire/event/item/decompressed limits, equivalent
identity/gzip/deflate parse results, Unicode/escaping/numeric byte counts,
overflow, exact multi-event admission charges, and zero allocation/reallocation
for counting prebuilt fixtures. `cargo xtask check` runs these tests, including
the profiling example, without unstable speed thresholds. The profiler now emits
39 rows, retaining the old `serialize_size_only` phase alongside
`serialized_size_counted` so future comparisons can exercise both algorithms.

## SQLite statement reuse

SQLite remains the default and only implemented storage backend. This iteration
changes SQL execution overhead, not the storage architecture: eight fixed SQL
statements in inbox enqueue/index drain are cached per connection and reused
within event loops. Statements are returned before commit; rusqlite clears their
bindings on cache return, so queued payload parameters are not retained between
calls. The default statement cache is bounded at 16 entries. WAL FULL, transaction
boundaries, capacity checks, deduplication, and group sizes remain unchanged.

The baseline is `a57b5a0`; the SQL candidate is `da7ec27`. Both use release builds
on the same macOS arm64 target described above. The phase probe processes 256
events per phase, with a fresh database for each size/group combination. Three
timing runs per version alternate baseline/candidate, candidate/baseline,
baseline/candidate. The first catalog call is cold; later calls benefit from the
cache. No builds or other benchmark processes run concurrently with measurements.

| Phase, group 64 | Event size | Baseline mean/event, median of runs | Candidate mean/event, median of runs |
| --- | ---: | ---: | ---: |
| Durable enqueue | 1 KiB | 12.08 µs | 9.21 µs |
| Index drain | 1 KiB | 24.60 µs | 14.80 µs |
| Durable enqueue | 10 KiB | 34.40 µs | 32.61 µs |
| Index drain | 10 KiB | 72.80 µs | 55.00 µs |
| Durable enqueue | 64 KiB | 254.20 µs | 254.83 µs |
| Index drain | 64 KiB | 207.26 µs | 194.17 µs |

Small-event indexing benefits most in this fixture (approximately 40% lower
time/event). Large-event enqueue does not show an improvement. Storage-dependent
phases vary: 10 KiB baseline drain spans 55.17–79.04 µs/event and candidate spans
52.74–75.61 µs/event. These are exploratory observations, not confidence intervals
or sustainable EPS promises.

The cost is retained native SQLite memory. After fresh enqueue the candidate
retains 7,584 additional bytes; after drain it retains 25,632 additional bytes
in each size/group-64 case. Rust-requested allocation bytes/event increase slightly
(about 5 during enqueue and 13 during drain), rather than decrease. Statement
reuse primarily avoids SQL preparation work; it is not an allocation-reduction
claim. These measurements include SQLite page caches and do not represent process
RSS or a universal cache-size budget.

[Raw phase and HTTP reports](../tests/profiling/results/macos-arm64/sqlite-statements/)
retain every run. HTTP uses the same simple padded workload as earlier tests:
30,000 requests per phase at 1 KiB padding, 6,000 at 64 KiB. Each invocation starts
a fresh database, then runs concurrency 8 followed by 64 on that database. Three
baseline/candidate pairs alternate order as above. After observing a 115 ms
candidate p99 at 64 KiB, two additional pairs were run for that size in reverse
orders. No samples were excluded. All 480,000 submitted requests received ACKs
without request errors; this is not full-payload readback or crash verification.
The phase probe separately verifies every indexed payload.

| Padding / concurrency | Runs/version | Baseline ACK/s | Candidate ACK/s | Baseline ACK p99 | Candidate ACK p99 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 KiB / 8 | 3 | 2,660 | 2,762 | 4.51 ms | 4.36 ms |
| 1 KiB / 64 | 3 | 15,584 | 19,215 | 7.34 ms | 5.70 ms |
| 64 KiB / 8 | 5 | 1,420 | 1,428 | 11.67 ms | 10.61 ms |
| 64 KiB / 64 | 5 | 2,308 | 2,395 | 46.17 ms | 41.74 ms |

Each cell is the median of per-run results, not a pooled percentile. The small
event stress improvement is consistent across these short runs: baseline
15,503–15,597 ACK/s versus candidate 18,996–19,292. Large-event behavior is noisy:
baseline stress p99 spans 36.14–65.16 ms and candidate spans 31.92–115.34 ms;
candidate stress throughput spans 1,833–2,620 ACK/s. The outlier's cause is not
established. We make no large-event tail-latency improvement or sustainable
capacity claim. Follow up with longer constrained Linux runs and sync/checkpoint
profiling before attributing this variability to storage or scheduling.

Median sampled RSS at concurrency 64 was 21.84 → 21.97 MiB for 1 KiB, and
63.55 → 63.98 MiB for 64 KiB. These samples are not hard memory bounds. HTTP
reports record the baseline executable hash
`f6ca5f046c5f65082343b918f83359a44a1ebc8f05f17bfa882163d34373b67b`
and candidate hash
`765a4dd4368e55fe13f659fa31b760b2546aa516bc048bea1c62898d7ff340b4`.

### Benchmark preserved binaries

`cargo xtask benchmark --server-binary PATH` skips rebuilding and runs a preserved
executable. It records SHA-256 and byte size without putting local paths into the
report. Supplied binaries are labeled `supplied_binary_unknown` because build
flags cannot be inferred; record the actual build profile in experiment metadata.
Keep each executable unchanged throughout the run. Relative paths resolve from
the caller's working directory.

```sh
cargo build --release --locked -p oxi-server -p xtask
cp target/release/oxiscope target/candidate-server
target/release/xtask benchmark --server-binary target/candidate-server \
  --requests 30000 --concurrency 8 --overload-concurrency 64 \
  --payload-bytes 1024 --report target/candidate-http.json
```

This supports automated baseline/candidate comparisons without switching source
or compiling during timed runs. Without the option, the command still builds the
release server and now records its hash too. Regression tests verify content
identity and path-free metadata, and SQL tests exercise warmed-cache rollback,
schema invalidation, retries, parameter rebinding, and cache eviction.
