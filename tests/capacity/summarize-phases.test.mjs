import test from 'node:test';
import assert from 'node:assert/strict';
import { phaseReport } from './phases.mjs';

function fixture() {
  const load = (n) => ({ scheduled: n, sent: n, acknowledged: n, rejected: 0, ambiguous: 0,
    client_schedule_misses: 0, client_schedule_miss_reasons: { scheduler_late_only: 0, concurrency_exhausted_only: 0, scheduler_late_and_concurrency_exhausted: 0 },
    outcomes: { '200_acknowledged': n }, elapsed_seconds: 2, acknowledged_per_second: n / 2 });
  return { load_profile: 'phased', settings: { rate: null, seconds: 4 }, load: { ...load(6), elapsed_seconds: 4, acknowledged_per_second: 1.5 },
    phases: [1, 2].map((rate, index) => ({ index, rate, seconds: 2, start_offset_seconds: index * 2, end_offset_seconds: (index + 1) * 2, load: load(rate * 2) })),
    queue_samples: [
      { seconds: 1, queue: { pending_events: 3, pending_bytes: 300 } },
      { seconds: 2, queue: { pending_events: 2, pending_bytes: 200 } },
      { seconds: 2.5, error: 'queue_sample_failed' },
      { seconds: 3, queue: { pending_events: 0, pending_bytes: 0 } },
      { seconds: 4, queue: { pending_events: 99, pending_bytes: 9900 } },
    ],
  };
}
test('phase summary keeps cohorts and assigns queue observations to half-open windows', () => {
  const report = fixture();
  const result = phaseReport(report, [{ rate: 1, seconds: 2 }, { rate: 2, seconds: 2 }]);
  assert.equal(result.phases[0].load.acknowledged, 2);
  assert.equal(result.phases[0].queue_observations.max_pending_events, 3);
  assert.equal(result.phases[1].queue_observations.max_pending_events, 2);
  assert.equal(result.phases[1].queue_observations.failed, 1);
  assert.equal(result.phases[1].queue_observations.first_empty_offset_seconds, 1);
  assert.equal(result.phases[1].queue_observations.last.seconds, 3);
  assert.equal(phaseReport({}), null);
  assert.throws(() => phaseReport({}, []), /load profile/);
  const constant = fixture();
  constant.load_profile = 'constant';
  constant.phases = [constant.phases[0]];
  constant.load = constant.phases[0].load;
  constant.settings = { rate: 1, seconds: 2 };
  assert.equal(phaseReport(constant).load_profile, 'constant');
  constant.settings.rate = null;
  assert.throws(() => phaseReport(constant), /inconsistent profile settings/);
});
test('phase summary rejects discontinuous schedules, mismatched plans and aggregate accounting', () => {
  for (const change of [
    (r) => r.phases[1].start_offset_seconds++,
    (r) => r.phases[1].index = 0,
    (r) => r.phases[0].rate = 0,
    (r) => r.phases[0].load.elapsed_seconds = 3,
    (r) => { r.load.elapsed_seconds = 2; r.load.acknowledged_per_second = 3; },
    (r) => r.phases[0].load.acknowledged_per_second++,
    (r) => r.load.acknowledged_per_second = Infinity,
    (r) => r.load.scheduled++,
    (r) => r.phases[1].load.outcomes['200_acknowledged']--,
    (r) => r.settings.seconds++,
    (r) => r.settings.rate = 2,
    (r) => r.phases[0].load.client_schedule_miss_reasons.scheduler_late_only++,
  ]) {
    const report = fixture(); change(report);
    assert.throws(() => phaseReport(report));
  }
  assert.throws(() => phaseReport(fixture(), [{ rate: 2, seconds: 2 }, { rate: 2, seconds: 2 }]), /phase plan mismatch/);
});
