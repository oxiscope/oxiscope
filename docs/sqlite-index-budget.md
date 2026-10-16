# SQLite indexing byte-budget experiment

Receipt commits and indexing share one writer. This experiment varies the
logical payload budget of an indexing transaction while retaining WAL FULL,
automatic checkpoints, the 256-event limit and the 10 ms post-index delay.
The server default remains 4 MiB.

## Findings

Keep the 4 MiB default. Smaller budgets reduced some large-event ACK tails and
sampled RSS, but increased backlog and explicit rejection at the same offered
load. None of these short runs establishes a sustainable lossless capacity.
All 12 measured runs completed with zero ambiguous responses, zero final
pending events and matching ACK/indexed deltas: 549,480 acknowledged events in
total. The 1,200 sampled measured-run event reads all succeeded. Warmup traffic
is accounted separately, and every attempt is retained.

The [raw reports and metadata](../tests/capacity/results/firecracker-linux-x86_64/index-budget/)
record the measured server/client source `388bf06`, binary hashes and individual
attempts. The matrix runner and result summarizer have separate commits because
they do not change the measured binaries.

### Large events: 6,000 scheduled per run

Pass 1 runs budgets from largest to smallest; pass 2 reverses the order.
Rejections are HTTP 503; missed sends are never sent or retried by the client.

| Budget | Pass | ACK | Rejected | Missed sends | ACK p99 ms | Observed pending peak | Drain s | Peak server RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 MiB | 1 | 5,531 | 0 | 469 | 624.7 | 71 | 0.252 | 51.38 |
| 4 MiB | 2 | 5,810 | 0 | 190 | 580.7 | 73 | 0.252 | 53.11 |
| 1 MiB | 1 | 5,719 | 234 | 47 | 467.1 | 1,006 | 0.252 | 45.96 |
| 1 MiB | 2 | 5,635 | 329 | 36 | 418.8 | 1,006 | 0.755 | 47.43 |
| 256 KiB | 1 | 3,749 | 2,243 | 8 | 382.0 | 1,021 | 5.035 | 41.64 |
| 256 KiB | 2 | 3,738 | 2,262 | 0 | 213.5 | 1,021 | 5.035 | 35.34 |

The 256 KiB setting reaches the logical queue limit and rejects about 37% of
scheduled events. Its lower RSS and some lower ACK tails come with materially
lower useful acceptance and longer recovery. The 1 MiB setting also approaches
queue capacity. The 4 MiB setting has no explicit rejection, but the client
misses 190–469 scheduled sends. Long ACKs can occupy client slots; the current
miss counter combines exhausted slots and scheduler lateness. A zero-reject
run is therefore not evidence that all 300 offered events/s were handled.

Guest block-layer writes over the load/drain/readback bracket were 1,291–1,313
MiB at 4 MiB, 1,375–1,409 MiB at 1 MiB, and 1,117–1,120 MiB at 256 KiB.
The last setting writes less in total while accepting substantially fewer
events; these totals are not evidence of lower write cost per accepted event.
Guest iowait was approximately 49–57% across these runs. That supports further
storage/scheduling investigation, but does not isolate fsync cost or host I/O
as the sole cause of latency.

### Small events: 100,000 scheduled per run

All sent events were acknowledged; the remaining schedule slots were missed.
There were no rejected or ambiguous responses.

| Budget | Pass | ACK | Missed sends | ACK p99 ms | Peak server RSS MiB |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 MiB | 1 | 77,462 | 22,538 | 169.0 | 23.94 |
| 4 MiB | 2 | 99,978 | 22 | 16.9 | 22.07 |
| 1 MiB | 1 | 82,106 | 17,894 | 145.3 | 22.34 |
| 1 MiB | 2 | 72,530 | 27,470 | 171.8 | 22.39 |
| 256 KiB | 1 | 98,808 | 1,192 | 17.3 | 21.87 |
| 256 KiB | 2 | 88,414 | 11,586 | 111.6 | 22.00 |

Variability within a setting is large: the unchanged 4 MiB setting ranges from
16.9 to 169 ms p99. These two repetitions do not support a causal ranking.
Small batches also often hit the event-count or available-backlog limit before
the byte budget. All settings retain substantial guest memory headroom in this
experiment; sampled minimum available memory across all runs was about 157 MiB.
The host driver averaged 6–22% of one CPU over each measured invocation, but
this does not rule out short scheduler stalls or contention on the shared host.

## Next experiment

The follow-up [catch-up scheduling experiment](sqlite-index-catch-up.md) tests
this cadence tradeoff with six 60-second HTTP runs and explicit missed-send
reason counters. It also retains the default configuration.

Retain the current default and durability contract. Compare indexing cadence
under sustained backlog: a smaller batch with the fixed 10 ms delay can throttle
the consumer even when reducing individual writer stalls. Any adaptive scheduler
must bound receipt waiting and indexing starvation, and be evaluated with longer
steady-state and burst/recovery trials. Record client slot exhaustion separately
from scheduler lateness so a lower rejection count cannot hide unsent load.
Correlate host/guest scheduling and storage flushes before changing checkpoint
ownership or claiming a stable capacity improvement.

## Method

The target is a Firecracker Linux x86_64 guest with 1 vCPU, 256 MiB RAM and a
dedicated 2 GiB ext4 data image. The release HTTP load generator runs on the
Linux host and connects directly over the guest tap. It is outside the guest
resource budget, but shares physical host resources with the VMM. There is no
reverse proxy or TLS in this comparison.

The matrix compares 4 MiB, 1 MiB and 256 KiB indexing budgets in forward and
reverse order. Each attempt starts a fresh database and server, warms it for
3 seconds, waits for warmup indexing to drain, and then measures 20 seconds of
open-loop offered load. The queue capacity is 64 MiB, HTTP concurrency is 128,
request timeout is 10 seconds and the post-load drain timeout is 120 seconds.

| Profile | Payload padding | Offered events/s | Warmup events/s |
| --- | ---: | ---: | ---: |
| Small | 1 KiB | 5,000 | 1,000 |
| Large | 64 KiB | 300 | 100 |

Padding is deterministic varied ASCII; serialized events are larger than the
padding, so a 256 KiB batch holds only three large events. Its consumer service
ceiling is below 300 events/s once indexing work and receipt commits are added
to the 10 ms delay. This profile deliberately exposes the backlog tradeoff.
Events share one issue and are synthetic; SDK, gzip, TLS and production event
distributions are separate experiments.

The load generator does not retry. It reports rejected requests, ambiguous
outcomes and missed send slots separately. Verification reads the first up to
100 acknowledged completions; indexed-count reconciliation subtracts the
warmup count and assumes exclusive use. Neither check is a full-payload or
power-loss durability test.

Resource snapshots bracket load, drain and sampled readback. The 2-second
memory samples can miss peaks; RSS is not allocation volume or a complete
guest memory budget. Disk counters measure guest block-layer writes, excluding
physical host write amplification. Guest limits exclude VMM and host cache.
`drain_seconds` begins after outstanding HTTP responses and the after-load
queue query, not at the final scheduled request. Percentiles remain per run.

## Reproduce

Build the same source revision's server and load generator before measurement:

```sh
cargo build --release --locked -p oxi-server -p xtask
```

Prepare an isolated lab using the existing
[Firecracker deployment procedure](deployment.md). The matrix runner expects
`LAB_DIR/guest` to execute commands in that guest and `LAB_DIR/pid` to identify
the owned VMM. Create `/data/index-budget-experiment-only` only on the dedicated
experiment data image: the runner removes that image's `/data/oxiscope` directory
between attempts. Install the current guest service and start its memory monitor
before running the matrix.

```sh
bash tests/capacity/firecracker/index-budget-matrix.sh SOURCE_DIR LAB_DIR NEW_OUTPUT_DIR
node tests/capacity/summarize-index-budget.mjs NEW_OUTPUT_DIR > NEW_SUMMARY.json
node --test tests/capacity/summarize*.test.mjs
```

The runner atomically creates a new output directory and each attempt directory;
it refuses existing output paths and retains failed attempts. The summarizer
preserves missing/truncated reports as visible entries, validates load accounting
and retains warmup, queue recovery and resource evidence. Inspect attempt exit
statuses and raw artifacts before interpreting a summary. Summaries are derived
output; choose a new output filename when retaining multiple versions.
