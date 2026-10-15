import test from 'node:test';
import assert from 'node:assert/strict';
import { processStat, resources, metrics, snapshot } from './summarize.mjs';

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
