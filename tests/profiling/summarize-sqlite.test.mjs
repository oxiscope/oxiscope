import assert from 'node:assert/strict';
import test from 'node:test';
import { summarize } from './summarize-sqlite.mjs';

function fixture() {
  return { schema_version: 1, mode: 'manual', synchronous: 2, events: 2, verified_events: 2,
    json_bytes_per_event: 1024, wal_autocheckpoint_pages: 0,
    final_queue: { pending_events: 0, indexed_events: 2 }, timed_work_us: 15000,
    final_checkpoint: { busy: 0, log_pages: 2, checkpointed_pages: 2, elapsed: { secs: 0, nanos: 1000000 } },
    samples: [
      { events: 1, enqueue_elapsed_us: 5000, enqueue: { normalization_us: 0, precommit_us: 1000, commit_us: 4000 },
        drains: [{ events: 1, elapsed_us: 1000, timing: { normalization_us: 0, precommit_us: 500, commit_us: 500 } }],
        checkpoint: { elapsed: { secs: 0, nanos: 1000000 } } },
      { events: 1, enqueue_elapsed_us: 1000, enqueue: { normalization_us: 0, precommit_us: 500, commit_us: 500 },
        drains: [{ events: 1, elapsed_us: 4000, timing: { normalization_us: 0, precommit_us: 1000, commit_us: 3000 } }],
        checkpoint: { elapsed: { secs: 0, nanos: 2000000 } } },
    ] };
}
test('same-batch totals do not add unrelated stage percentiles', () => {
  const result = summarize(fixture());
  assert.equal(result.cycle.max_ms, 7);
  assert.equal(result.enqueue.max_ms + result.drain.max_ms + result.checkpoint.max_ms, 11);
  assert.equal(result.timed_work_ms, 15);
  assert.equal(result.slowest_enqueue_cycles[0].index, 0);
  assert.equal(result.slowest_enqueue_cycles[0].enqueue_commit_ms, 4);
});
test('reject invalid accounting, timings, durability and missing verification', () => {
  for (const mutate of [
    r => { r.timed_work_us = 14000; },
    r => { r.synchronous = 1; },
    r => { r.verified_events = 1; },
    r => { r.samples[0].enqueue.commit_us = -1; },
    r => { r.samples[0].drains[0].events = 0; },
    r => { r.final_checkpoint.elapsed.nanos = 1e9; },
    r => { r.samples[0].enqueue.commit_us = 999999; },
    r => { r.samples[0].drains[0].events = 0.5; },
    r => { r.samples[0].events = 65; },
    r => { r.json_bytes_per_event = '/private/path'; },
    r => { r.wal_autocheckpoint_pages = 1000; },
    r => { r.final_checkpoint.busy = 1; },
    r => { r.final_checkpoint.checkpointed_pages = 1; },
  ]) {
    const report = fixture(); mutate(report);
    assert.throws(() => summarize(report));
  }
});
test('auto checkpoints remain inside commit, not a fabricated separate phase', () => {
  const report = fixture(); report.mode = 'auto'; report.wal_autocheckpoint_pages = 1000;
  for (const sample of report.samples) sample.checkpoint = null;
  report.timed_work_us = 12000;
  const result = summarize(report);
  assert.equal(result.checkpoint.max_ms, 0);
  assert.equal(result.timed_work_ms, 12);
  assert.equal(result.enqueue_commit.max_ms, 4);
});
