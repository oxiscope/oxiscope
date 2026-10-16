// Controlled HTTP fixture: phase 0 cannot finish until phase 1 sends a request.
// This verifies the load generator's boundary behavior, not server durability.
import assert from 'node:assert/strict';
import { createServer } from 'node:http';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, writeFileSync, readFileSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { phaseReport } from '../capacity/phases.mjs';

const directory = mkdtempSync(join(tmpdir(), 'phased-capacity-'));
const events = new Map();
let held;
let heldOnce = false;
let releasedAcrossBoundary = false;
const json = (res, value) => { res.writeHead(200, { 'content-type': 'application/json' }); res.end(JSON.stringify(value)); };
const server = createServer(async (req, res) => {
  if (req.method === 'POST') {
    let body = '';
    for await (const chunk of req) body += chunk;
    const event = JSON.parse(body.split('\n')[2]);
    events.set(event.event_id, event);
    const index = Number.parseInt(event.event_id.slice(16), 16);
    const ack = () => json(res, { id: event.event_id, accepted: 1, queued: true, durability: 'sqlite_wal_full' });
    if (index < 20 && !heldOnce) { held = ack; heldOnce = true; }
    else {
      ack();
      if (index >= 20 && held) { held(); held = null; releasedAcrossBoundary = true; }
    }
  } else if (req.url === '/api/v1/queue') {
    json(res, { pending_events: 0, pending_bytes: 0, indexed_events: events.size });
  } else {
    json(res, events.get(req.url.split('/').at(-1)) ?? {});
  }
});
let child;
try {
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const base = `http://127.0.0.1:${server.address().port}`;
  const config = join(directory, 'config.json');
  writeFileSync(config, JSON.stringify({ dsn: `${base.replace('://', '://test@')}/1`, api_token: 'fixture-token' }), { mode: 0o600 });
  const reportPath = resolve('target/phased-capacity-smoke.json');
  child = spawn(resolve(`target/release/xtask${process.platform === 'win32' ? '.exe' : ''}`), [
    'capacity', '--base-url', base, '--config', config,
    '--phase', '20:1', '--phase', '20:1', '--concurrency', '8', '--timeout-secs', '3', '--report', reportPath,
  ], { stdio: 'inherit' });
  const timer = setTimeout(() => child.kill('SIGKILL'), 15000);
  try {
    const [code] = await once(child, 'exit');
    assert.equal(code, 0);
  } finally { clearTimeout(timer); }
  const report = JSON.parse(readFileSync(reportPath, 'utf8'));
  assert.equal(releasedAcrossBoundary, true, 'phase 1 must start before phase 0 completes');
  assert.equal(report.load_profile, 'phased');
  assert.equal(report.load.scheduled, 40);
  assert.equal(report.load.acknowledged, events.size);
  assert.equal(report.load.ambiguous, 0);
  // Allow incidental client scheduling misses on busy CI workers. Each phase
  // still must send, and late responses must remain in the originating cohort.
  const receivedByPhase = [0, 0];
  for (const id of events.keys()) receivedByPhase[Number.parseInt(id.slice(16), 16) < 20 ? 0 : 1]++;
  assert.ok(receivedByPhase.every((count) => count > 0));
  assert.deepEqual(report.phases.map((phase) => phase.load.acknowledged), receivedByPhase);
  assert.equal(report.verification.verified, events.size);
  assert.equal(phaseReport(report).phases.length, 2);
} finally {
  if (child && child.exitCode === null && child.signalCode === null) child.kill('SIGKILL');
  server.closeAllConnections();
  await new Promise((done) => server.close(done));
  rmSync(directory, { recursive: true, force: true });
}
