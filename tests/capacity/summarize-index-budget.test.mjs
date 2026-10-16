import test from 'node:test';
import assert from 'node:assert/strict';
import { mkdtempSync, mkdirSync, writeFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { summarizeMatrix } from './summarize-index-budget.mjs';

test('matrix keeps incomplete attempts and validates measured settings and warmup counts', () => {
  const dir = mkdtempSync(join(tmpdir(), 'index-summary-'));
  try {
    mkdirSync(join(dir, 'completed'));
    mkdirSync(join(dir, 'interrupted'));
    const write = (file, value) => writeFileSync(join(dir, 'completed', file), JSON.stringify(value));
    const report = {
      status: 'completed', drained: true, drain_seconds: 0.5,
      settings: { rate: 2, seconds: 1, payload_padding_bytes: 1024 },
      load: { scheduled: 2, sent: 2, acknowledged: 2, rejected: 0, ambiguous: 0, client_schedule_misses: 0 },
      initial_queue: { indexed_events: 2, pending_events: 0, pending_bytes: 0 },
      final_queue: { indexed_events: 4, pending_events: 0, pending_bytes: 0 },
      verification: { sampled: 2, verified: 2 },
    };
    write('report.json', report);
    write('settings.json', { ...report.settings, index_batch_bytes: 262144 });
    write('warmup.json', { ...report, initial_queue: { ...report.initial_queue, indexed_events: 0 }, final_queue: report.initial_queue });
    const summary = summarizeMatrix(dir);
    assert.equal(summary.cases.length, 2);
    assert.equal(summary.cases[0].initial_indexed_matches_warmup, true);
    assert.equal(summary.cases[0].reconciliation.acknowledged_matches_indexed_delta, true);
    assert.equal(summary.cases[0].drain_seconds, 0.5);
    assert.equal(summary.cases[0].resources, null);
    assert.equal(summary.cases[1].report_status, 'missing');
    writeFileSync(join(dir, 'interrupted', 'warmup.json'), JSON.stringify(report));
    writeFileSync(join(dir, 'interrupted', 'report.json'), '{"load":');
    const interrupted = summarizeMatrix(dir).cases[1];
    assert.equal(interrupted.report_status, 'invalid_json');
    assert.equal(interrupted.warmup.status, 'completed');
    assert.deepEqual(interrupted.parse_errors, [{ file: 'report.json', error: 'invalid_json' }]);
    report.initial_queue.indexed_events = 1;
    write('report.json', report);
    assert.equal(summarizeMatrix(dir).cases[0].initial_indexed_matches_warmup, false);
    write('settings.json', { ...report.settings, rate: 3 });
    assert.throws(() => summarizeMatrix(dir), /settings mismatch/);
    const settings = { ...report.settings, index_catch_up: true, index_batch_bytes: 262144, index_delay_ms: 10, queue_max_bytes: 67108864 };
    write('settings.json', settings);
    assert.throws(() => summarizeMatrix(dir), /effective server settings mismatch/);
    Object.assign(report.initial_queue, { index_catch_up: true, index_batch_bytes: 262144, index_delay_ms: 10, max_pending_bytes: 67108864 });
    write('report.json', report);
    write('warmup.json', report);
    assert.doesNotThrow(() => summarizeMatrix(dir));
    settings.index_catch_up = false;
    write('settings.json', settings);
    assert.throws(() => summarizeMatrix(dir), /effective server settings mismatch/);
    for (const field of ['index_batch_bytes', 'index_delay_ms', 'queue_max_bytes']) {
      const missing = { ...settings };
      delete missing[field];
      write('settings.json', missing);
      assert.throws(() => summarizeMatrix(dir), new RegExp(`invalid ${field}`));
    }
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});
