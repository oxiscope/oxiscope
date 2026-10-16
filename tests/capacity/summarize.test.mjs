import test from 'node:test';
import assert from 'node:assert/strict';
import { processStat, resources, metrics, snapshot, capacityReport } from './summarize.mjs';

function report() {
  return {
    status: 'completed', drained: true, drain_seconds: 1.25,
    load: { scheduled: 12, sent: 11, acknowledged: 10, rejected: 1, ambiguous: 0, client_schedule_misses: 1 },
    initial_queue: { pending_events: 0, pending_bytes: 0, indexed_events: 5 },
    queue_after_load: { pending_events: 4, pending_bytes: 4096, indexed_events: 11 },
    final_queue: { pending_events: 0, pending_bytes: 0, indexed_events: 15 },
    queue_samples: [{ error: 'queue_sample_failed' }, { queue: { pending_events: 2, pending_bytes: 2048, indexed_events: 13 } }],
    verification: { sampled: 3, verified: 3 },
  };
}
test('capacity summary reconciles indexed deltas after warmup and retains recovery observations', () => {
  const r = report();
  const result = capacityReport(r);
  assert.equal(result.drain_seconds, 1.25);
  assert.equal(result.reconciliation.indexed_delta, 10);
  assert.equal(result.reconciliation.acknowledged_matches_indexed_delta, true);
  assert.equal(result.observed_queue_peak.pending_events, 4);
  assert.equal(result.observed_queue_peak.pending_bytes, 4096);
  r.final_queue.indexed_events--;
  assert.equal(capacityReport(r).reconciliation.acknowledged_matches_indexed_delta, false);
  r.initial_queue.pending_events = 1;
  assert.equal(capacityReport(r).reconciliation.acknowledged_matches_indexed_delta, null);
  r.initial_queue.pending_events = 0;
  r.load.rejected = 0; r.load.ambiguous = 1;
  assert.equal(capacityReport(r).reconciliation.acknowledged_matches_indexed_delta, null);
});
test('capacity summary rejects misleading completion and broken accounting, retains failed runs', () => {
  for (const mutate of [
    (r) => r.load.sent++,
    (r) => r.load.acknowledged--,
    (r) => r.load.rejected = -1,
    (r) => r.drained = false,
    (r) => r.final_queue.pending_events = 1,
    (r) => r.verification.verified = 2,
    (r) => r.verification.sampled = 11,
    (r) => r.drain_seconds = Infinity,
    (r) => r.queue_samples[1].queue.pending_bytes = -1,
  ]) {
    const r = report(); mutate(r);
    assert.throws(() => capacityReport(r));
  }
  const failed = report();
  failed.status = 'drain_timeout'; failed.drained = false; failed.final_queue = null;
  assert.equal(capacityReport(failed).reconciliation.acknowledged_matches_indexed_delta, null);
});
test('new missed-send reasons reconcile while historical reports remain supported', () => {
  const r = report();
  assert.doesNotThrow(() => capacityReport(r));
  r.load.client_schedule_miss_reasons = {
    scheduler_late_only: 0, concurrency_exhausted_only: 1,
    scheduler_late_and_concurrency_exhausted: 0,
  };
  assert.doesNotThrow(() => capacityReport(r));
  r.load.client_schedule_miss_reasons.scheduler_late_only = 1;
  assert.throws(() => capacityReport(r), /missed-send accounting/);
  r.load.client_schedule_miss_reasons.scheduler_late_only = -1;
  assert.throws(() => capacityReport(r), /invalid scheduler_late_only/);
  delete r.load.client_schedule_miss_reasons.scheduler_late_only;
  assert.throws(() => capacityReport(r), /invalid scheduler_late_only/);
});

test('process stat parses spaces and parentheses without shifting CPU fields', () => {
  const fields = Array(20).fill('0'); fields[0] = 'S'; fields[11] = '150'; fields[12] = '50'; fields[19] = '987';
  assert.deepEqual(processStat(`42 (worker (one) busy) ${fields.join(' ')}`), { pid: 42, comm: 'worker (one) busy', ticks: 200, start: 987 });
  assert.throws(() => processStat('42 (short) S'));
});
test('CPU accounting excludes duplicated guest time and treats process replacement as unknown', () => {
  const before = snapshot('100\ncpu 10 0 10 70 5 0 0 5 9 0\n');
  const after = snapshot('110\ncpu 50 0 30 90 15 0 0 15 39 0\n');
  before.processes = [{ name: 'server', pid: 1, start: 1, ticks: 10 }];
  after.processes = [{ name: 'server', pid: 1, start: 1, ticks: 210 }];
  const r = resources(before, after, []);
  assert.equal(r.guest_cpu_percent.busy_excluding_iowait_and_steal, 60);
  assert.equal(r.guest_cpu_percent.iowait, 10);
  assert.equal(r.process_cpu.server.percent_of_one_core, 20);
  after.processes[0].start = 2;
  assert.equal(resources(before, after, []).process_cpu.server.percent_of_one_core, null);
});
test('memory samples exclude boundary seconds and other server PIDs, flag unexpected proxies', () => {
  const rows = metrics('epoch,pid,rss_kib,nginx_rss_kib,caddy_rss_kib,mem_available_kib\n99,42,99999,0,0,0\n100,42,99999,0,0,0\n101,42,1024,2048,0,4096\n105,99,99999,0,0,0\n109,42,2048,0,0,3072\n110,42,99999,0,32768,0\n111,42,99999,0,0,0\n');
  const before = { epoch: 100, cpu: Array(8).fill(0), processes: [{ name: 'oxiscope', pid: 42, start: 1, ticks: 0 }], disk: null };
  const after = { ...before, epoch: 110, cpu: [1, 0, 0, 9, 0, 0, 0, 0] };
  const m = resources(before, after, rows).sampled_memory;
  assert.equal(m.samples, 2); assert.equal(m.peak_summed_process_rss_mib, 3); assert.equal(m.min_guest_available_mib, 3);
  assert.equal(m.peak_caddy_rss_mib, 0);
  assert.equal(m.validation.excluded_boundary_samples, 2);
  assert.equal(m.validation.excluded_identity_samples, 1);
  assert.deepEqual(m.validation.unexpected_proxy_names, ['nginx']);
  assert.equal(m.validation.unexpected_proxy_samples, 1);
  assert.equal(resources(before, after, []).sampled_memory.peak_server_rss_mib, null);
  const restarted = { ...after, processes: [{ name: 'oxiscope', pid: 42, start: 2, ticks: 0 }] };
  assert.equal(resources(before, restarted, rows).sampled_memory.samples, 0);
  assert.equal(resources(before, restarted, rows).sampled_memory.validation.stable_server_identity, false);
});
test('block layer sectors use 512 bytes independent of filesystem block size', () => {
  const before = snapshot('100\ncpu 0 0 0 1 0 0 0 0\n254 16 vdb 1 0 4 8 2 0 16 5 0 2 5\n');
  const after = snapshot('101\ncpu 0 0 0 2 0 0 0 0\n254 16 vdb 1 0 6 8 2 0 20 5 0 2 5\n');
  assert.deepEqual(resources(before, after, []).data_device_io, { read_bytes: 1024, written_bytes: 2048 });
});
