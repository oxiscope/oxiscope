import { validateLoad } from './summarize.mjs';

const countFields = ['scheduled', 'sent', 'acknowledged', 'rejected', 'ambiguous', 'client_schedule_misses'];
const reasonFields = ['scheduler_late_only', 'concurrency_exhausted_only', 'scheduler_late_and_concurrency_exhausted'];
const integer = (n, max) => Number.isSafeInteger(n) && n >= 1 && n <= max;
function validateRate(load) {
  const elapsed = load.elapsed_seconds;
  const actual = load.acknowledged_per_second;
  const expected = load.acknowledged / elapsed;
  if (!Number.isFinite(elapsed) || elapsed <= 0 || !Number.isFinite(actual)
    || Math.abs(actual - expected) > 1e-9 * Math.max(1, expected)) throw new Error('invalid ACK rate denominator');
}

export function phaseReport(report, expected) {
  if (report.load_profile === undefined && expected === undefined) return null;
  if (!['constant', 'phased'].includes(report.load_profile)) throw new Error('invalid load profile');
  if (!Array.isArray(report.phases) || !integer(report.phases.length, 8)) throw new Error('invalid phase count');
  if (expected !== undefined && (!Array.isArray(expected) || expected.length !== report.phases.length)) throw new Error('phase plan mismatch');
  validateLoad(report.load);
  validateRate(report.load);
  let offset = 0;
  const totals = Object.fromEntries(countFields.map((field) => [field, 0]));
  const reasons = Object.fromEntries(reasonFields.map((field) => [field, 0]));
  const outcomes = {};
  const phases = report.phases.map((phase, index) => {
    if (phase.index !== index || !integer(phase.rate, 100000) || !integer(phase.seconds, 3600)
      || phase.start_offset_seconds !== offset || phase.end_offset_seconds !== offset + phase.seconds) throw new Error('invalid phase schedule');
    if (expected && (expected[index].rate !== phase.rate || expected[index].seconds !== phase.seconds)) throw new Error('phase plan mismatch');
    offset += phase.seconds;
    validateLoad(phase.load);
    validateRate(phase.load);
    if (phase.load.scheduled !== phase.rate * phase.seconds || phase.load.elapsed_seconds !== phase.seconds) throw new Error('invalid phase accounting or denominator');
    for (const field of countFields) totals[field] += phase.load[field];
    for (const field of reasonFields) {
      const n = phase.load.client_schedule_miss_reasons?.[field];
      if (!Number.isSafeInteger(n) || n < 0) throw new Error('invalid phase miss reasons');
      reasons[field] += n;
    }
    if (!phase.load.outcomes || typeof phase.load.outcomes !== 'object' || Array.isArray(phase.load.outcomes)) throw new Error('invalid phase outcomes');
    let sent = 0;
    for (const [key, n] of Object.entries(phase.load.outcomes)) {
      if (!Number.isSafeInteger(n) || n < 0) throw new Error('invalid phase outcome count');
      sent += n;
      outcomes[key] = (outcomes[key] ?? 0) + n;
    }
    if (sent !== phase.load.sent) throw new Error('phase outcomes do not reconcile');
    const observations = (report.queue_samples ?? []).filter((sample) => sample.seconds >= phase.start_offset_seconds && sample.seconds < phase.end_offset_seconds);
    const samples = observations.filter((sample) => sample.queue).sort((a, b) => a.seconds - b.seconds);
    const firstEmpty = samples.find((sample) => sample.queue.pending_events === 0);
    return {
      ...phase,
      queue_observations: {
        successful: samples.length, failed: observations.length - samples.length,
        max_pending_events: samples.length ? Math.max(...samples.map((sample) => sample.queue.pending_events)) : null,
        max_pending_bytes: samples.length ? Math.max(...samples.map((sample) => sample.queue.pending_bytes)) : null,
        last: samples.at(-1) ?? null,
        first_empty_offset_seconds: firstEmpty ? firstEmpty.seconds - phase.start_offset_seconds : null,
      },
    };
  });
  if (offset > 3600 || offset !== report.settings.seconds || totals.scheduled > 10000000) throw new Error('invalid total phase work');
  if (report.load.elapsed_seconds + 1e-9 < offset) throw new Error('aggregate duration shorter than schedule');
  if (report.load_profile === 'constant'
    ? phases.length !== 1 || report.settings.rate !== phases[0].rate
    : report.settings.rate !== null) throw new Error('inconsistent profile settings');
  for (const field of countFields) if (totals[field] !== report.load[field]) throw new Error(`phase aggregate mismatch: ${field}`);
  for (const field of reasonFields) if (reasons[field] !== report.load.client_schedule_miss_reasons?.[field]) throw new Error(`phase reason mismatch: ${field}`);
  for (const key of new Set([...Object.keys(outcomes), ...Object.keys(report.load.outcomes ?? {})])) {
    if ((outcomes[key] ?? 0) !== (report.load.outcomes?.[key] ?? 0)) throw new Error('phase outcome aggregate mismatch');
  }
  return {
    load_profile: report.load_profile, phases,
    methodology: {
      outcomes: 'Attributed to scheduled phase, including responses completed after its end; per-phase ACK/s divides this cohort count by scheduled duration, not in-window completion throughput.',
      queue: 'Periodic observations assigned by query start offset to half-open phase windows; query latency and sampling gaps limit boundary accuracy. First empty sample is an observation, not proof of sustained recovery.',
      latency: 'Per-phase request latency; do not average phase percentiles. The aggregate histogram remains separate.',
    },
  };
}
