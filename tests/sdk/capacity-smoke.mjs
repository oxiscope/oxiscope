// Exercise the remote-load contract against an isolated, normally indexing server.
import assert from 'node:assert/strict';
import { spawn, execFileSync } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, writeFileSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createServer } from 'node:net';

const directory = mkdtempSync(join(tmpdir(), 'oxiscope-capacity-'));
const listener = createServer();
listener.listen(0, '127.0.0.1');
await once(listener, 'listening');
const port = listener.address().port;
await new Promise((done) => listener.close(done));
const base = `http://127.0.0.1:${port}`;
const suffix = process.platform === 'win32' ? '.exe' : '';
const binary = resolve(`target/release/oxiscope${suffix}`);
const args = ['--data-dir', join(directory, 'data'), '--port', String(port)];
let server;
try {
  const configPath = join(directory, 'config.json');
  writeFileSync(configPath, execFileSync(binary, [...args, 'config']), { mode: 0o600 });
  // Exercise multiple small indexing batches through the real HTTP writer.
  server = spawn(binary, [...args, 'serve', '--index-batch-bytes', '4096', '--index-catch-up', 'true'], { stdio: 'ignore' });
  const exited = once(server, 'exit');
  for (let attempt = 0; ; attempt++) {
    assert.equal(server.exitCode, null, 'server exited during startup');
    try {
      const response = await fetch(`${base}/health/ready`, { signal: AbortSignal.timeout(500) });
      if (response.ok) break;
    } catch {}
    assert.ok(attempt < 100, 'server startup timed out');
    await new Promise((done) => setTimeout(done, 50));
  }
  const reportPath = resolve('target/capacity-smoke.json');
  const load = spawn(resolve(`target/release/xtask${suffix}`), [
    'capacity', '--base-url', base, '--config', configPath,
    '--rate', '50', '--seconds', '2', '--concurrency', '16',
    '--report', reportPath,
  ], { stdio: 'inherit' });
  const timer = setTimeout(() => load.kill('SIGKILL'), 30000);
  try {
    const [code] = await once(load, 'exit');
    assert.equal(code, 0, 'capacity command failed');
  } finally {
    clearTimeout(timer);
  }
  const report = JSON.parse(readFileSync(reportPath, 'utf8'));
  assert.equal(report.status, 'completed');
  const timestamps = [report.started_at, report.load_finished_at, report.finished_at].map(Date.parse);
  assert.ok(timestamps.every(Number.isFinite), 'UTC correlation timestamps required');
  assert.ok(timestamps[0] <= timestamps[1] && timestamps[1] <= timestamps[2]);
  assert.ok(report.load.elapsed_seconds >= 2, 'measure complete offered-load window');
  assert.equal(report.client_platform.arch, process.arch === 'arm64' ? 'aarch64' : process.arch === 'x64' ? 'x86_64' : process.arch);
  assert.ok(report.client_platform.os);
  assert.ok(report.client_platform.family);

  assert.equal(report.load.scheduled, 100);
  assert.equal(report.load.sent + report.load.client_schedule_misses, 100);
  const reasons = report.load.client_schedule_miss_reasons;
  assert.deepEqual(Object.keys(reasons).sort(), ['concurrency_exhausted_only', 'scheduler_late_and_concurrency_exhausted', 'scheduler_late_only']);
  assert.equal(Object.values(reasons).reduce((sum, count) => sum + count, 0), report.load.client_schedule_misses);
  assert.equal(report.load.sent, report.load.acknowledged + report.load.rejected + report.load.ambiguous);
  assert.ok(report.load.acknowledged > 0);
  assert.equal(report.load.rejected, 0);
  assert.equal(report.load.ambiguous, 0);
  assert.equal(report.initial_queue.indexed_events, 0);
  assert.equal(report.initial_queue.index_batch_bytes, 4096);
  assert.equal(report.initial_queue.index_catch_up, true);
  assert.equal(report.initial_queue.index_delay_ms, 10);
  assert.equal(report.final_queue.indexed_events, report.load.acknowledged);
  assert.equal(report.final_queue.pending_events, 0);
  assert.ok(report.queue_after_load);
  assert.equal(report.verification.verified, report.verification.sampled);
  assert.ok(report.verification.sampled > 0);
  const credentials = JSON.parse(readFileSync(configPath, 'utf8'));
  assert.ok(!JSON.stringify(report).includes(credentials.api_token));
  assert.ok(!JSON.stringify(report).includes(credentials.dsn));
  server.kill('SIGTERM');
  await exited;
} finally {
  if (server && server.exitCode === null && server.signalCode === null) {
    const exited = once(server, 'exit');
    server.kill('SIGKILL');
    await exited;
  }
  rmSync(directory, { recursive: true, force: true });
}
