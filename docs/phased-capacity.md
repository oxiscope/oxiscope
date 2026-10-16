# Continuous rate sweeps and burst recovery

The [catch-up experiment](sqlite-index-catch-up.md) showed a throughput/latency
tradeoff at a fixed high rate. This follow-up compares the default fixed 4 MiB
configuration with opt-in 1 MiB catch-up under continuous changing load. Both
budget and scheduling differ; this is a configuration comparison, not an
isolated test of catch-up's causal effect. Server defaults and WAL FULL remain
unchanged.

## Phased load contract

The Rust capacity client accepts repeated `--phase RATE:SECONDS`, mutually
exclusive with explicit `--rate` and `--seconds`. Limits are eight phases,
1..100,000 events/s, positive integer durations, at most 3,600 total seconds and
10 million scheduled events. All phases share one clock and global event-ID
sequence. No inflight join, queue query or drain is inserted at a phase boundary;
only the final phase is followed by request completion, drain and sampled reads.

Responses and missed slots are assigned to their originally scheduled phase.
Phase ACK/s divides that cohort's acknowledged count by scheduled phase duration,
including responses that finish later. It is not the number of completions that
occurred inside the phase window. Overall ACK/s retains the actual elapsed time
through the final response. Neither metric includes subsequent drain time.
Phase percentiles are separate distributions and must not be averaged together.

Queue observations are grouped by query start offsets into half-open phase
windows. Sampling gaps and query latency limit precision. The first empty
observation in a recovery phase is an observed clearance, not proof that backlog
remained empty afterward. Requests continue during recovery.

All latency histograms are allocated before the timing clock starts. Three
phases plus the overall result request 38,400,128 bytes of histogram storage on
the load generator; the eight-phase limit bounds this to 86,400,288 bytes.
This is not total client RSS, and is outside the guest's server memory budget.
Constant-mode reports retain existing aggregate fields and add one phase.

Tests cover strict work limits, conflicting arguments, boundary offsets and
out-of-order completions. A controlled HTTP fixture withholds phase 0's response
until a phase 1 request arrives, proving phase transitions do not await earlier
responses. That fixture tests the generator; it makes no server-durability claim.

## Experiment method

Target: Linux x86_64 Firecracker, 1 vCPU, 256 MiB RAM, no swap, dedicated fresh
4 GiB ext4 data image. The release generator runs on the same physical Linux
host, directly over the guest tap, outside the guest CPU/RAM budget. Host cache,
VMM memory and physical host contention are not included in that budget.
No proxy, TLS or gzip is used. Compilation finishes before timing begins.

Each attempt starts a fresh database and server. Warmup offers 100 events/s for
3 seconds and drains before measurement. Both configurations use a 64 MiB
logical pending budget, 10 ms indexing delay, 128 client slots, 10-second request
timeout and 120-second final drain timeout. Events have 64 KiB deterministic
varied ASCII padding and one shared issue; JSON is larger than the padding.

| Profile | Phase 0 | Phase 1 | Phase 2 | Scheduled events |
| --- | --- | --- | --- | ---: |
| Sweep | 100 EPS × 20 s | 200 EPS × 20 s | 300 EPS × 20 s | 12,000 |
| Burst/recovery | 100 EPS × 20 s | 600 EPS × 10 s | 100 EPS × 30 s | 11,000 |

For each profile, run fixed 4 MiB then catch-up 1 MiB, followed by the reverse
order: eight independent 60-second runs. This is an ascending sweep within each
attempt; higher-rate phases inherit database and workload history. It is not
an independent steady-state capacity measurement at each rate.

The monitor samples memory and data space every 2 seconds and stops the server
below 512 MiB free disk. Resource snapshots bracket load, final drain and sampled
readback. Reported disk bytes are guest block-layer traffic, not occupied disk
space or physical host write amplification. Sampled RSS can miss peaks.

All warmup and measured effective server settings are checked through the
authenticated queue API. Count reconciliation subtracts warmup's indexed count
and assumes exclusive use. Only the first up to 100 measured ACK completions
are read back; no full-payload, crash or power-loss verification is performed.
Rejected, ambiguous and unsent requests remain distinct. Miss reasons describe
observed client conditions, not a direct CPU or OS-scheduler diagnosis.

## Reproduce

```sh
cargo build --release --locked -p oxi-server -p xtask
target/release/xtask capacity --base-url http://127.0.0.1:8080 \
  --config PRIVATE_CONFIG.json --phase 100:20 --phase 600:10 --phase 100:30 \
  --concurrency 128 --payload-bytes 65536 --report NEW_REPORT.json
```

For the constrained matrix, prepare an isolated guest using the
[deployment procedure](deployment.md). Install the current service/monitor and
use a fresh 4 GiB data image. The runner expects `LAB_DIR/guest` to execute guest
commands and `LAB_DIR/pid` to identify the owned VMM. Create
`/data/phased-capacity-experiment-only` only on the dedicated data image; the
runner deletes `/data/oxiscope` between attempts. Start the monitor with
`OXISCOPE_LAB_MIN_FREE_KIB=524288`.

```sh
bash tests/capacity/firecracker/phased-capacity-matrix.sh SOURCE_DIR LAB_DIR NEW_OUTPUT_DIR
node tests/capacity/summarize-index-budget.mjs NEW_OUTPUT_DIR > NEW_SUMMARY.json
node --test tests/capacity/summarize*.test.mjs
```

The runner refuses existing output directories and preserves every attempted
run. Standalone `capacity --report` and shell redirection can overwrite existing
files, so use new report names outside the guarded matrix. The summary validates
phase plans, counters, denominators and effective configuration, retains missing
or truncated attempts, and explicitly labels sampling and cohort limitations.
