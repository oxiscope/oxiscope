import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { basename, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';

function finite(value) {
  assert.ok(Number.isFinite(value) && value >= 0, 'expected finite nonnegative timing');
  return value;
}
function durationMs(value) {
  assert.ok(Number.isInteger(value.secs) && value.secs >= 0);
  assert.ok(Number.isInteger(value.nanos) && value.nanos >= 0 && value.nanos < 1e9);
  return finite(value.secs * 1000 + value.nanos / 1e6);
}
function distribution(values) {
  const sorted = values.map(finite).sort((a, b) => a - b);
  assert.ok(sorted.length > 0);
  const percentile = p => sorted[Math.ceil(p * sorted.length) - 1];
  return { count: sorted.length, mean_ms: sorted.reduce((a, b) => a + b, 0) / sorted.length,
    p50_ms: percentile(0.5), p95_ms: percentile(0.95), p99_ms: percentile(0.99), max_ms: sorted.at(-1) };
}

function validateTiming(value, elapsed) {
  const stages = ['normalization_us', 'precommit_us', 'commit_us'].map(key => finite(value[key]));
  assert.ok(stages.reduce((a, b) => a + b, 0) <= finite(elapsed) + 0.001,
    'stage timings must fit inside enclosing elapsed time');
}

export function summarize(report) {
  assert.equal(report.schema_version, 1);
  assert.ok(['auto', 'manual'].includes(report.mode));
  assert.equal(report.synchronous, 2);
  assert.ok([1024, 65536].includes(report.json_bytes_per_event));
  assert.equal(report.wal_autocheckpoint_pages, report.mode === 'auto' ? 1000 : 0);
  assert.ok(Number.isInteger(report.events) && report.events > 0 && report.events <= 4096);
  assert.equal(report.verified_events, report.events);
  assert.equal(report.final_queue.pending_events, 0);
  assert.equal(report.final_queue.indexed_events, report.events);
  assert.ok(report.samples.length > 0 && report.samples.length <= 4096);
  assert.equal(report.samples.reduce((n, s) => n + s.events, 0), report.events);
  const cycles = report.samples.map((sample, index) => {
    assert.ok(Number.isInteger(sample.events) && sample.events > 0 && sample.events <= 64);
    validateTiming(sample.enqueue, sample.enqueue_elapsed_us);
    for (const drain of sample.drains) {
      assert.ok(Number.isInteger(drain.events) && drain.events > 0);
      validateTiming(drain.timing, drain.elapsed_us);
    }
    assert.equal(sample.drains.reduce((n, d) => n + d.events, 0), sample.events);
    assert.equal(sample.checkpoint != null, report.mode === 'manual');
    const checkpoint = sample.checkpoint ? durationMs(sample.checkpoint.elapsed) : 0;
    const drain = sample.drains.reduce((n, d) => n + finite(d.elapsed_us) / 1000, 0);
    const enqueue = finite(sample.enqueue_elapsed_us) / 1000;
    return { index, events: sample.events, enqueue_ms: enqueue, drain_ms: drain,
      enqueue_precommit_ms: finite(sample.enqueue.precommit_us) / 1000,
      enqueue_commit_ms: finite(sample.enqueue.commit_us) / 1000,
      drain_commit_ms: sample.drains.reduce((n, d) => n + finite(d.timing.commit_us) / 1000, 0),
      checkpoint_ms: checkpoint, cycle_ms: enqueue + drain + checkpoint };
  });
  const finalCheckpoint = durationMs(report.final_checkpoint.elapsed);
  assert.equal(report.final_checkpoint.busy, 0);
  assert.ok(Number.isInteger(report.final_checkpoint.log_pages) && report.final_checkpoint.log_pages >= 0);
  assert.equal(report.final_checkpoint.log_pages, report.final_checkpoint.checkpointed_pages,
    'no-reader probe must finish checkpoint work before reporting total');
  const total = cycles.reduce((n, c) => n + c.cycle_ms, finalCheckpoint);
  assert.ok(Math.abs(total - finite(report.timed_work_us) / 1000) <= Math.max(0.001, total * 1e-9),
    'timed work must include all cycle work and final checkpoint');
  return { mode: report.mode, events: report.events, json_bytes_per_event: report.json_bytes_per_event,
    wal_autocheckpoint_pages: report.wal_autocheckpoint_pages,
    timed_work_ms: total, final_checkpoint_ms: finalCheckpoint,
    enqueue: distribution(cycles.map(c => c.enqueue_ms)),
    enqueue_commit: distribution(cycles.map(c => c.enqueue_commit_ms)),
    drain: distribution(cycles.map(c => c.drain_ms)),
    drain_commit: distribution(cycles.map(c => c.drain_commit_ms)),
    checkpoint: distribution(cycles.map(c => c.checkpoint_ms)),
    cycle: distribution(cycles.map(c => c.cycle_ms)),
    slowest_enqueue_cycles: [...cycles].sort((a, b) => b.enqueue_ms - a.enqueue_ms).slice(0, 3),
    slowest_cycles: [...cycles].sort((a, b) => b.cycle_ms - a.cycle_ms).slice(0, 3),
  };
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  const files = process.argv.slice(2);
  assert.ok(files.length > 0 && files.length <= 64, 'provide 1..64 probe JSON paths');
  console.log(JSON.stringify({ schema_version: 1,
    notes: ['Nearest-rank percentiles of batch wall times, not HTTP latency. Stage percentiles must not be added.',
      'Cycle totals include explicit manual checkpoints; final checkpoint is in timed_work_ms but outside cycle distribution.',
      'Slow-cycle records preserve same-batch correlation. Commit includes automatic checkpoint work.',
      'Do not combine traced and untraced runs or different platforms when making timing comparisons.'],
    runs: files.map(file => ({ source: basename(file), ...summarize(JSON.parse(readFileSync(file, 'utf8'))) }))
  }, null, 2));
}
