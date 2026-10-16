// Usage: node tests/capacity/summarize.mjs DIRECTORY [METRICS_CSV]
// Consumes completed report/snapshot triples; never reads credentials or keys.
import { readFileSync, readdirSync, existsSync, writeFileSync } from 'node:fs';
import { resolve, join } from 'node:path';
import { pathToFileURL } from 'node:url';

export function processStat(line) {
  const match = /^(\d+) \((.*)\) (.*)$/.exec(line.trim());
  if (!match) throw new Error('invalid process stat');
  const fields = match[3].split(/\s+/); // Starts at field 3 (state).
  const ticks = Number(fields[11]) + Number(fields[12]);
  const start = Number(fields[19]);
  if (!Number.isFinite(ticks) || !Number.isFinite(start)) throw new Error('incomplete process stat');
  return { pid: Number(match[1]), comm: match[2], ticks, start };
}
export function snapshot(text) {
  const lines = text.trim().split('\n');
  const epoch = Number(lines[0]);
  const cpuLine = lines.find((line) => line.startsWith('cpu '));
  if (!Number.isFinite(epoch) || !cpuLine) throw new Error('invalid snapshot');
  // guest/guest_nice are already included in user/nice: exclude fields 9 and 10.
  const cpu = cpuLine.trim().split(/\s+/).slice(1, 9).map(Number);
  if (cpu.length !== 8 || cpu.some((n) => !Number.isFinite(n))) throw new Error('invalid CPU counters');
  const processes = [];
  for (let i = 0; i < lines.length; i++) {
    const marker = /^PROCESS (\S+) (\d+)$/.exec(lines[i]);
    if (!marker) continue;
    const stat = processStat(lines[i + 1]);
    if (stat.pid !== Number(marker[2])) throw new Error('snapshot PID mismatch');
    processes.push({ ...stat, name: marker[1] });
  }
  const disk = lines.map((line) => line.trim().split(/\s+/)).find((f) => f[2] === 'vdb');
  return { epoch, cpu, processes, disk: disk ? { read_sectors: Number(disk[5]), written_sectors: Number(disk[9]) } : null };
}
export function metrics(text) {
  const lines = text.trim().split('\n');
  const columns = lines.shift().split(',');
  return lines.filter(Boolean).map((line) => Object.fromEntries(line.split(',').map((v, i) => [columns[i], v === '' ? null : Number(v)])));
}
export function resources(before, after, rows, hz = 100) {
  const seconds = after.epoch - before.epoch;
  if (seconds <= 0) throw new Error('snapshot bracket must have positive duration');
  const delta = after.cpu.map((v, i) => v - before.cpu[i]);
  if (delta.some((v) => v < 0)) throw new Error('CPU counter reset');
  const total = delta.reduce((a, b) => a + b, 0);
  const percent = (v) => total > 0 ? v / total * 100 : null;
  const names = [...new Set([...before.processes, ...after.processes].map((p) => p.name))];
  const processCpu = {};
  for (const name of names) {
    const old = before.processes.filter((p) => p.name === name);
    const current = after.processes.filter((p) => p.name === name);
    const pairs = current.map((p) => [p, old.find((q) => p.pid === q.pid && p.start === q.start)]);
    const complete = old.length === current.length && pairs.every(([p, q]) => q && p.ticks >= q.ticks);
    processCpu[name] = { matched_processes: pairs.filter(([, q]) => q).length, complete_pid_set: complete, percent_of_one_core: complete ? pairs.reduce((sum, [p, q]) => sum + p.ticks - q.ticks, 0) / hz / seconds * 100 : null };
  }
  const serverBefore = before.processes.filter((p) => p.name === 'oxiscope');
  const serverAfter = after.processes.filter((p) => p.name === 'oxiscope');
  const stableServer = serverBefore.length === 1 && serverAfter.length === 1
    && serverBefore[0].pid === serverAfter[0].pid && serverBefore[0].start === serverAfter[0].start;
  // Whole-second snapshot timestamps cannot attribute boundary-second samples.
  const window = rows.filter((r) => r.epoch > before.epoch && r.epoch < after.epoch);
  const samples = window.filter((r) => stableServer && r.pid === serverBefore[0].pid);
  const unexpectedProxies = ['nginx', 'caddy'].filter((name) => !names.includes(name)
    && samples.some((r) => r[`${name}_rss_kib`] > 0));
  const sampleValidation = {
    stable_server_identity: stableServer,
    server_pid: stableServer ? serverBefore[0].pid : null,
    excluded_boundary_samples: rows.filter((r) => r.epoch === before.epoch || r.epoch === after.epoch).length,
    excluded_identity_samples: window.length - samples.length,
    unexpected_proxy_names: unexpectedProxies,
    unexpected_proxy_samples: samples.filter((r) => unexpectedProxies.some((name) => r[`${name}_rss_kib`] > 0)).length,
  };
  const finite = (key) => samples.map((r) => r[key]).filter((v) => typeof v === 'number' && Number.isFinite(v));
  const peak = (key) => finite(key).length ? Math.max(...finite(key)) / 1024 : null;
  const available = finite('mem_available_kib');
  const sums = samples.filter((r) => ['rss_kib', 'nginx_rss_kib', 'caddy_rss_kib'].every((k) => typeof r[k] === 'number' && Number.isFinite(r[k]))).map((r) => (r.rss_kib + r.nginx_rss_kib + r.caddy_rss_kib) / 1024);
  const diskDelta = before.disk && after.disk ? Object.fromEntries(Object.keys(before.disk).map((k) => [k.replace('sectors', 'bytes'), (after.disk[k] - before.disk[k]) * 512])) : null;
  return { snapshot_start_epoch: before.epoch, snapshot_end_epoch: after.epoch, snapshot_seconds: seconds, guest_cpu_percent: { busy_excluding_iowait_and_steal: percent(total - delta[3] - delta[4] - delta[7]), iowait: percent(delta[4]), steal: percent(delta[7]), idle: percent(delta[3]) }, process_cpu: processCpu, data_device_io: diskDelta, sampled_memory: { validation: sampleValidation, samples: samples.length, peak_server_rss_mib: peak('rss_kib'), peak_nginx_rss_mib: peak('nginx_rss_kib'), peak_caddy_rss_mib: peak('caddy_rss_kib'), peak_summed_process_rss_mib: sums.length ? Math.max(...sums) : null, min_guest_available_mib: available.length ? Math.min(...available) / 1024 : null } };
}
function count(value, name) {
  if (!Number.isSafeInteger(value) || value < 0) throw new Error(`invalid ${name}`);
  return value;
}
export function validateLoad(load) {
  for (const name of ['scheduled', 'sent', 'acknowledged', 'rejected', 'ambiguous', 'client_schedule_misses']) count(load?.[name], name);
  if (load.scheduled !== load.sent + load.client_schedule_misses
    || load.sent !== load.acknowledged + load.rejected + load.ambiguous) throw new Error('inconsistent load accounting');
  if (load.client_schedule_miss_reasons !== undefined) {
    const reasons = load.client_schedule_miss_reasons;
    const total = ['scheduler_late_only', 'concurrency_exhausted_only', 'scheduler_late_and_concurrency_exhausted']
      .reduce((sum, name) => sum + count(reasons?.[name], name), 0);
    if (total !== load.client_schedule_misses) throw new Error('inconsistent missed-send accounting');
  }
}
// Count reconciliation assumes an exclusive target; sampled reads do not establish
// that every acknowledged ID survived. Keep that distinction in machine output.
export function capacityReport(report) {
  const load = report.load;
  validateLoad(load);
  const queues = [report.initial_queue, report.queue_after_load, report.final_queue,
    ...(report.queue_samples ?? []).filter((s) => s.queue).map((s) => s.queue)].filter(Boolean);
  for (const queue of queues) {
    for (const name of ['pending_events', 'pending_bytes', 'indexed_events']) count(queue[name], name);
  }
  if (typeof report.drain_seconds !== 'number' || !Number.isFinite(report.drain_seconds) || report.drain_seconds < 0) throw new Error('invalid drain duration');
  const initial = report.initial_queue;
  const final = report.final_queue;
  const delta = initial && final ? final.indexed_events - initial.indexed_events : null;
  const comparable = initial?.pending_events === 0 && final?.pending_events === 0 && load.ambiguous === 0;
  if (report.status === 'completed' && (!report.drained || final?.pending_events !== 0)) throw new Error('completed report has not drained');
  const verification = report.verification;
  count(verification?.sampled, 'sampled');
  count(verification?.verified, 'verified');
  if (verification.verified > verification.sampled || verification.sampled > load.acknowledged) throw new Error('inconsistent verification accounting');
  if (report.status === 'completed' && verification.verified !== verification.sampled) throw new Error('completed report failed sampled verification');
  return {
    initial_queue: initial, final_queue: final, drained: report.drained, drain_seconds: report.drain_seconds,
    reconciliation: {
      indexed_delta: delta,
      acknowledged_matches_indexed_delta: comparable ? delta === load.acknowledged : null,
      assumption: 'Exclusive client, no concurrent deletion or other indexing; count equality is not full-ID or payload verification.',
    },
    observed_queue_peak: {
      pending_events: queues.length ? Math.max(...queues.map((q) => q.pending_events)) : null,
      pending_bytes: queues.length ? Math.max(...queues.map((q) => q.pending_bytes)) : null,
      scope: 'Initial, after-load, final and successful periodic observations; transients may be missed.',
    },
  };
}
export function summarize(directory, metricsPath = join(directory, 'metrics.csv')) {
  const rows = existsSync(metricsPath) ? metrics(readFileSync(metricsPath, 'utf8')) : [];
  const cases = [];
  for (const file of readdirSync(directory).filter((f) => f.endsWith('-after.txt')).sort()) {
    const name = file.slice(0, -10);
    const reportPath = join(directory, `${name}.json`);
    const beforePath = join(directory, `${name}-before.txt`);
    if (!existsSync(reportPath) || !existsSync(beforePath)) continue;
    const report = JSON.parse(readFileSync(reportPath, 'utf8'));
    const before = snapshot(readFileSync(beforePath, 'utf8'));
    const after = snapshot(readFileSync(join(directory, file), 'utf8'));
    const queueSamples = (report.queue_samples ?? []).filter((s) => s.queue);
    const queueSummary = { samples: queueSamples.length, failed_samples: (report.queue_samples ?? []).length - queueSamples.length, max_pending_events: queueSamples.length ? Math.max(...queueSamples.map((s) => s.queue.pending_events)) : null, max_pending_bytes: queueSamples.length ? Math.max(...queueSamples.map((s) => s.queue.pending_bytes)) : null };
    cases.push({ ...capacityReport(report), queue_samples_summary: queueSummary, name, report_status: report.status, settings: { rate: report.settings.rate, seconds: report.settings.seconds, payload_padding_bytes: report.settings.payload_padding_bytes }, load: report.load, queue_after_load: report.queue_after_load, verification: report.verification, resources: resources(before, after, rows) });
  }
  return { schema_version: 1, methodology: { clock_ticks_per_second: 100, resource_window: 'Guest snapshot bracket, including load, drain, verification and snapshot overhead; not exact request-load interval.', process_cpu: 'Matched PID and starttime only; 100% is one core; snapshot epoch timestamps have one-second precision.', guest_cpu: 'Counter proportions exclude duplicate guest fields; iowait and steal reported separately.', memory: 'Guest-epoch samples strictly inside snapshot bracket, excluding ambiguous whole-second boundaries, matched to the same Oxiscope PID/starttime in both snapshots. Unexpected proxy RSS is retained and flagged. Sampled peaks can miss transients. Summed RSS double-counts shared pages; excludes VMM and host cache.', disk: 'Guest vdb block-layer sectors multiplied by 512; includes filesystem and WAL writes, not physical host device writes.', comparison: 'Exploratory runs; client schedule misses and rejected requests remain in outcomes. Completion is not a lossless capacity verdict.' }, cases };
}
if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  if (!process.argv[2]) throw new Error('usage: summarize.mjs DIRECTORY [METRICS_CSV]');
  const directory = resolve(process.argv[2]);
  const report = summarize(directory, process.argv[3]);
  const output = join(directory, 'summary.json');
  writeFileSync(output, JSON.stringify(report, null, 2) + '\n');
  console.log(`Summarized ${report.cases.length} completed cases: ${output}`);
}
