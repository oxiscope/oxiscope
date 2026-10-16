# SQLite backlog scheduling experiment

The [byte-budget experiment](sqlite-index-budget.md) found that smaller indexing
batches with a fixed delay could reduce some ACK tails while increasing backlog
and rejection. This follow-up keeps the byte budget small and removes the
post-batch delay only while successful indexing continues.

## Findings

Catch-up is useful as an opt-in throughput/recovery tradeoff, but these results
do not justify changing the default. At the same 256 KiB budget it accepted
41.17% and 46.30% more events than fixed waiting in the two passes. Its ACK p99
also increased, and both runs still saturated the pending queue and rejected
events. The 4 MiB default accepted the most events in each pass.

The [raw reports, metadata and summary](../tests/capacity/results/firecracker-linux-x86_64/index-catch-up/)
retain all six measured attempts. Server/client binaries use source `6cecc38`;
later CLI-help and orchestration changes do not change their measured behavior.
Each run schedules 18,000 events. There are zero ambiguous outcomes, all final
queues are empty, and all 85,391 measured ACKs match indexed-count deltas after
warmup. All 600 sampled measured-run event reads succeed. These checks do not
verify every event payload or establish power-loss durability.

| Setting | Pass | ACK | HTTP 503 | Unsent: slots exhausted | ACK p99 ms | Observed pending peak | Drain s | Peak RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Fixed 4 MiB | 1 | 17,658 | 0 | 342 | 534.5 | 69 | 0.253 | 59.34 |
| Fixed 4 MiB | 2 | 16,755 | 0 | 1,245 | 672.9 | 82 | 0.253 | 57.54 |
| Fixed 256 KiB | 1 | 10,400 | 7,600 | 0 | 120.5 | 1,021 | 5.040 | 35.30 |
| Fixed 256 KiB | 2 | 10,514 | 7,486 | 0 | 111.4 | 1,021 | 5.288 | 34.27 |
| Catch-up 256 KiB | 1 | 14,682 | 3,318 | 0 | 254.3 | 1,021 | 1.009 | 41.82 |
| Catch-up 256 KiB | 2 | 15,382 | 2,618 | 0 | 295.9 | 1,021 | 3.959 | 48.84 |

The default's missed sends are exclusively concurrency-slot exhaustion; all
late-only and combined counters are zero in all six runs. This confirms that
the load generator's concurrency bound limits offered sends in these control
runs. It does not prove that increasing concurrency would improve acceptance
or provide a latency guarantee. None of the configurations accepts every
scheduled event at this offered rate.

Catch-up reduces rejection from about 42% to 15–18% of scheduled requests
compared with fixed 256 KiB batches. It also consumes more sampled RSS and more
guest I/O time while indexing more work. Guest iowait rises from about 47% to
62–63%; this counter does not attribute time specifically to SQLite fsync.
Measured guest block-layer writes are 3,122–3,158 MiB for fixed 256 KiB,
4,196–4,291 MiB for catch-up, and 3,903–4,006 MiB for the 4 MiB control. These
are cumulative write traffic, not occupied disk space; differing ACK counts
must be considered before interpreting write efficiency.

All runs retain substantial guest memory headroom (minimum sampled available
memory about 151 MiB). No OOM was observed, the disk guard did not trigger,
and minimum sampled data space was about 2,606 MiB. The monitor recorded one
`du` error during database-directory replacement between attempts; the retained
stderr and raw memory samples disclose this collection race.
The affected row falls outside all six measured resource windows.

## Next experiment

The follow-up [continuous phased-load experiment](phased-capacity.md) compares
the middle-sized candidate with the default during rate sweeps and bursts.
It retains the default and identifies repeatability as the next investigation.

Keep fixed 4 MiB as the default. The next useful comparison is a middle-sized
catch-up budget with a rate sweep below saturation, followed by a defined burst
and recovery window. Assess acceptance, ACK tails and indexing lag together;
do not select a configuration solely by ACK p99 or zero HTTP rejections.
Longer steady-state runs and storage/scheduling correlation are still needed
before claiming a sustainable low-cost capacity or changing checkpoint policy.

## Scheduling contract

`--index-catch-up true` is opt-in; the default remains `false`, with a 4 MiB
indexing budget and 10 ms indexing interval. WAL FULL and automatic checkpoints
remain unchanged.

After a successful nonempty indexing batch, catch-up sets the next indexing
deadline to now. The writer loops through receipt admission before another
bounded index batch. It restores the configured delay after an empty batch,
retains the existing error backoff, and stops indexing when the receipt channel
closes. Initial startup still waits for the configured interval. One empty
probe may follow the last nonempty batch; there is no continuously empty loop.

This policy checks receipts between batches, but does not impose a wall-clock
bound on SQL, fsync or scheduler delays. Tests synchronize the writer after its
first index batch, queue a receipt, and verify that its durable ACK completes
before the second index batch. Tests also cover backlog replay, idle/error waits,
explicit boolean CLI/env configuration and effective configuration reporting.

The authenticated `/api/v1/queue` response exposes `index_batch_bytes`,
`index_delay_ms` and `index_catch_up`. The runner verifies these actual server
values for warmup and measurement rather than relying solely on command lines.

## Method

Use a Linux x86_64 Firecracker guest with 1 vCPU, 256 MiB RAM, no swap and a fresh
4 GiB ext4 data image. The release Rust load generator runs on the same Linux
host, outside the guest resource budget, and sends direct HTTP/1.1 over the tap.
No proxy, TLS, gzip or SDK transport is in this comparison. Host scheduling,
VMM memory and host page cache remain outside the guest limits.

Each case starts a fresh database/server, warms with 100 events/s for 3 seconds,
waits for warmup indexing to drain, then offers 300 events/s for 60 seconds.
Events have 64 KiB deterministic varied ASCII padding and share one issue;
serialized JSON is larger than the padding. Client concurrency is 128, request
timeout 10 seconds, drain timeout 120 seconds, pending capacity 64 MiB and
indexing delay 10 ms. A dedicated monitor stops the server below 512 MiB free
data space. Memory sampling is every 2 seconds.

The three configurations run in forward and reverse order:

| Case | Indexing budget | Catch-up |
| --- | ---: | --- |
| Default control | 4 MiB | false |
| Small fixed batch | 256 KiB | false |
| Small catch-up batch | 256 KiB | true |

The build completes before any timing runs. Reports retain every attempt,
warmup, queue sample, resource snapshot and exit status. Count reconciliation
uses the indexed delta after warmup and assumes exclusive use. Readback checks
only the first up to 100 ACK completions per run, not every ID or full payload.
No crash or power failure is injected.

The client now distinguishes three mutually exclusive missed-send conditions:
late by more than 10 ms, no available concurrency slot, or both. Their counts
sum to total schedule misses. These are observed client conditions, not proof
of OS scheduler starvation or server CPU saturation. Late-only observations
can include client payload generation and runtime work. ACK latency excludes
the delay before the request task starts, so misses must remain part of any
capacity assessment.

Resource brackets include load, drain and sampled readback. Sampled RSS can miss
peaks. Guest block-layer writes are not physical host writes. `drain_seconds`
starts after outstanding request completion and the after-load queue query.
These two repetitions per setting are exploratory; they cannot establish an
SLO, sustainable maximum capacity or a cross-deployment improvement guarantee.

## Reproduce

Build a single source revision before starting the experiment:

```sh
cargo build --release --locked -p oxi-server -p xtask
```

Prepare an isolated lab as described in [deployment](deployment.md), with the
current guest service/monitor installed and a fresh 4 GiB data image. The runner
expects `LAB_DIR/guest` to execute guest commands and `LAB_DIR/pid` to identify
the owned VMM. Create `/data/index-catchup-experiment-only` only on this dedicated
data image: the runner deletes `/data/oxiscope` between cases. Start the monitor
with `OXISCOPE_LAB_MIN_FREE_KIB=524288` for this experiment.

```sh
bash tests/capacity/firecracker/index-catch-up-matrix.sh SOURCE_DIR LAB_DIR NEW_OUTPUT_DIR
node tests/capacity/summarize-index-budget.mjs NEW_OUTPUT_DIR > NEW_SUMMARY.json
```

New output directories are mandatory, so retries cannot overwrite earlier
attempts. Inspect raw statuses and failed/missing entries before interpretation.
The summarizer validates observed server settings for these new reports while
remaining compatible with earlier reports that predate configuration discovery.
