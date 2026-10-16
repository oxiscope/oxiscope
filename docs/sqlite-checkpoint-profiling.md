# SQLite commit and checkpoint attribution

This experiment keeps production WAL FULL and automatic checkpoint behavior
unchanged. It adds opt-in Store diagnostics and an isolated Rust probe to identify
where writer time goes before choosing an optimization.

SQLite normally performs automatic checkpoints on the committing thread once the
WAL reaches its page threshold (default 1000 pages). A commit can therefore include
both WAL commit and checkpoint work. See the [SQLite WAL documentation](https://www.sqlite.org/wal.html#performance_considerations).
These are wall-time observations; a commit duration is not an isolated fsync timer.

## Method

The [raw reports and metadata](../tests/profiling/results/firecracker-linux-x86_64/sqlite-checkpoint/)
come from an isolated Linux x86_64 Firecracker VM: 1 vCPU, 256 MiB RAM, no swap,
fresh ext4 data image, WAL FULL, release binary at `4578788`. Host storage is
encrypted NVMe/btrfs with NOCOW on the data image and no IOPS cap. The host is
shared, not CPU-pinned, and its page cache/VMM resources are outside guest RAM.
No comparison to a priced VPS or physical power-loss guarantee is implied.

Each untraced run processes 4096 exact-size JSON events (1 or 64 KiB), one issue,
in groups of 64. Each cycle enqueues a group, drains it through the real indexer,
and optionally checkpoints. Every run uses a fresh database and verifies all
indexed payloads afterward. Fixture generation, verification and reporting are
outside measured work. Both modes include a final PASSIVE checkpoint in total
timed work; it is outside the per-cycle distribution.

- `auto`: SQLite's actual 1000-page automatic checkpoint setting.
- `manual`: autocheckpoint disabled **in the probe only**, PASSIVE after each
  enqueue/drain cycle. This changes checkpoint frequency and placement, not only
  which timer receives the cost. It is an attribution experiment, not a proposed
  production policy or a background checkpoint implementation.

Three pairs per size run in auto/manual, manual/auto, auto/manual order. All
untraced work finishes before two separate traced runs (1024 events of 64 KiB).
RSS sampling at 500 ms and SSH control consume some guest resources. No warmup or
cache flushing is performed. Each untraced run has 64 samples, so its nearest-rank
p99 is also its maximum; these short traces do not establish stable tail quantiles.

**Artifact limitation:** the sampler raced with process exit during the first
64 KiB pair-3 auto attempt. A retry incorrectly reused the output filename and
overwrote a valid-looking JSON result. That observation cannot be recovered. The
retained pair-3 auto result is a rerun, and metadata records the loss. The dataset
does not contain every attempted invocation; this further limits comparisons.

## Observations

Total measured work includes enqueue, index drain, explicit checkpoints, and the
final checkpoint. The three retained durations are shown individually:

| Event size | Auto total work, seconds | Manual total work, seconds |
| --- | --- | --- |
| 1 KiB | 0.292 / 0.307 / 0.306 | 0.514 / 0.547 / 0.532 |
| 64 KiB | 3.524 / 10.367 / 6.940 | 2.826 / 8.993 / 2.856 |

Frequent manual checkpoints make small-event total work worse in this fixture.
Large-event runs vary substantially in both modes. Moving checkpoint work outside
commit is not free, and these observations do not justify changing the default.

Same-batch records help distinguish aggregate percentiles from actual slow calls:

| Retained run / zero-based cycle | Enqueue elapsed | Enqueue precommit | Enqueue commit |
| --- | ---: | ---: | ---: |
| 64 KiB auto pair 2 / 20 | 258.84 ms | 42.07 ms | 216.75 ms |
| 64 KiB auto pair 3 / 23 | 229.26 ms | 33.25 ms | 195.99 ms |
| 64 KiB manual pair 2 / 52 | 151.61 ms | 39.31 ms | 112.28 ms |

Commit dominates these selected slow enqueue calls, but significant latency
remains with autocheckpoint disabled. This does not isolate guest fsync, host
scheduling, page writes or storage contention as the cause. In auto pair 3 cycle
23, index drain also takes 234.87 ms, including 195.99 ms in commit. A production
writer shared by receipt and indexing can make other requests wait during such
work, but this probe has no HTTP queue and cannot measure that effect directly.

Separate whole-process `strace -f -c -w` runs show:

| 64 KiB / 1024 events | fsync calls | Cumulative fsync wall time | pwrite64 calls |
| --- | ---: | ---: | ---: |
| Auto | 134 | 0.553 s | 108,584 |
| Manual | 86 | 0.406 s | 95,425 |

These counters include setup, final checkpoint, verification, reporting and
teardown; tracing perturbs timing. They are not pooled with untraced results or
used to assign fsync cost to a particular batch. A group contains 4 MiB of logical
payload at 64 KiB/event; receipt and indexing each write payload and index data.
The probe did not directly trace automatic checkpoint boundaries within commit.
The reduction in traced flush calls motivates testing checkpoint cadence, but
does not establish a safe/faster production policy.

All 14 retained reports verify their requested payloads: 49,152 untraced events
and 2,048 traced events. Pending counts finish at zero. No OOM was reported.
The owned VM and tap were stopped/deleted after measurement; private images were
retained, and previous experiments were left intact.

## Reproduce and inspect

```sh
cargo build --release --locked -p oxi-catalog --example sqlite_latency
# Use a data-volume directory for TEMP_PARENT on the target machine.
target/release/examples/sqlite_latency auto 4096 65536 TEMP_PARENT > auto.json
target/release/examples/sqlite_latency manual 4096 65536 TEMP_PARENT > manual.json
node tests/profiling/summarize-sqlite.mjs auto.json manual.json > summary.json
node --test tests/profiling/summarize-sqlite.test.mjs
```

On Linux, use the single-run wrapper for future resource collection:

```sh
bash tests/profiling/run-sqlite-probe.sh \
  target/release/examples/sqlite_latency auto 4096 65536 TEMP_PARENT NEW_OUTPUT_DIR
```

It atomically claims a new output directory and refuses existing directories,
preventing a retry from overwriting an earlier attempt. It retains the profiler
report, stderr, before/after counters, memory samples and exit statuses even when
the profiler or sampler fails. Sampler process-exit races are tolerated; other
sampler failures produce a nonzero wrapper exit while preserving valid profiler
output. Check `after-error.txt` before using resource deltas, since the final
snapshot is best-effort. This wrapper was added after the recorded experiment to address its
artifact-loss failure; it was not the collector used for the published matrix.

Arguments are bounded to 1..4096 events and exact JSON sizes 1024 or 65536. Reports
include actual SQLite version, synchronous level, autocheckpoint setting, raw
per-cycle timings and checkpoint progress. Store diagnostics are off by default,
retain one sample, and clear it on failed enqueue/drain attempts. Precommit includes
SQL work and transaction acquisition; enqueue normalization is separate.

`PRAGMA wal_checkpoint(PASSIVE)` performs work, so it is never used as a passive
metrics query. A zero busy result can still leave pages outstanding when a reader
pins a snapshot; compare log and checkpointed page counts. The pinned-reader
regression test covers this [documented behavior](https://www.sqlite.org/pragma.html#pragma_wal_checkpoint).
The summarizer rejects incomplete final checkpoint work, mismatched verification
counts, impossible nested timings and inconsistent total accounting. It retains
same-cycle correlations rather than adding unrelated phase percentiles.

## Next experiment

The follow-up [indexing byte-budget experiment](sqlite-index-budget.md) now
measures the first part of this plan through real HTTP load. It retains the
default because smaller batches trade ACK tails for backlog and rejection.

Keep the default checkpoint setting. On the same constrained target, compare
smaller indexing byte budgets and carefully bounded checkpoint scheduling while
measuring real HTTP ACK tails, queue growth/recovery, total disk writes and reader
interference. Add host/guest scheduling and flush correlation to distinguish slow
commit causes. Any new checkpoint owner must handle partial progress, WAL growth,
shutdown and crash recovery; its work must remain inside the resource accounting.
