// Run after cargo build --release -p xtask. Requires Node and OpenSSL.
// Generates temporary CA/leaf keys; never changes machine trust stores.
import assert from 'node:assert/strict';
import { spawn, execFileSync } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, readFileSync, writeFileSync, rmSync } from 'node:fs';
import { createServer } from 'node:https';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';

const directory = mkdtempSync(join(tmpdir(), 'oxiscope-capacity-tls-'));
let server;
const file = (name) => join(directory, name);
const openssl = (...args) => execFileSync('openssl', args, { cwd: directory, stdio: 'pipe' });
const binary = resolve(`target/release/xtask${process.platform === 'win32' ? '.exe' : ''}`);
async function run(args) {
  const child = spawn(binary, ['capacity', '--config', file('config.json'), '--rate', '2', '--seconds', '1', '--report', file('report.json'), ...args]);
  let stderr = '';
  child.stdout.resume();
  child.stderr.on('data', (chunk) => { stderr += chunk; });
  const timer = setTimeout(() => child.kill('SIGKILL'), 20000);
  try {
    const [code] = await once(child, 'exit');
    return { code, stderr };
  } finally { clearTimeout(timer); }
}
try {
  openssl('req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1', '-subj', '/CN=Oxiscope test root', '-keyout', 'ca.key', '-out', 'ca.pem', '-addext', 'basicConstraints=critical,CA:TRUE', '-addext', 'keyUsage=critical,keyCertSign,cRLSign');
  openssl('req', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=localhost', '-keyout', 'leaf.key', '-out', 'leaf.csr');
  writeFileSync(file('leaf.ext'), 'subjectAltName=DNS:localhost\nbasicConstraints=critical,CA:FALSE\nkeyUsage=critical,digitalSignature,keyEncipherment\nextendedKeyUsage=serverAuth\n');
  openssl('x509', '-req', '-in', 'leaf.csr', '-CA', 'ca.pem', '-CAkey', 'ca.key', '-CAcreateserial', '-days', '1', '-extfile', 'leaf.ext', '-out', 'leaf.pem');
  writeFileSync(file('config.json'), JSON.stringify({ dsn: 'http://fixture@localhost/1', api_token: 'fixture-token' }), { mode: 0o600 });
  const ids = new Set();
  server = createServer({ key: readFileSync(file('leaf.key')), cert: readFileSync(file('leaf.pem')) }, async (request, response) => {
    assert.equal(request.httpVersion, '1.1');
    response.setHeader('content-type', 'application/json');
    if (request.url === '/api/v1/queue') {
      assert.equal(request.headers.authorization, 'Bearer fixture-token');
      response.end(JSON.stringify({ pending_events: 0, pending_bytes: 0, indexed_events: ids.size, worker_alive: true }));
    } else if (request.url === '/api/1/envelope/') {
      const chunks = [];
      for await (const chunk of request) chunks.push(chunk);
      const id = JSON.parse(Buffer.concat(chunks).toString().split('\n')[0]).event_id;
      ids.add(id);
      response.end(JSON.stringify({ id, accepted: 1, queued: true, durability: 'sqlite_wal_full' }));
    } else if (request.url.startsWith('/api/v1/events/')) {
      const id = request.url.split('/').at(-1);
      assert.ok(ids.has(id));
      response.end(JSON.stringify({ event_id: id }));
    } else { response.writeHead(404).end('{}'); }
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  const port = server.address().port;
  let result = await run(['--base-url', `https://localhost:${port}`, '--ca-cert', file('ca.pem')]);
  assert.equal(result.code, 0, result.stderr);
  const report = JSON.parse(readFileSync(file('report.json'), 'utf8'));
  assert.equal(report.load.acknowledged, 2);
  assert.equal(report.verification.verified, 2);
  assert.equal(report.settings.http_version, 'HTTP/1.1');
  assert.equal(report.settings.custom_ca, true);
  assert.equal(report.settings.certificate_validation, true);
  result = await run(['--base-url', `https://localhost:${port}`]);
  assert.notEqual(result.code, 0, 'untrusted test CA must fail');
  assert.match(result.stderr, /queue preflight failed/);
  result = await run(['--base-url', `https://127.0.0.1:${port}`, '--ca-cert', file('ca.pem')]);
  assert.notEqual(result.code, 0, 'hostname absent from certificate SAN must fail');
  assert.match(result.stderr, /queue preflight failed/);
  result = await run(['--base-url', `http://localhost:${port}`, '--ca-cert', file('ca.pem')]);
  assert.notEqual(result.code, 0, 'custom CA on plaintext HTTP must fail');
  assert.match(result.stderr, /requires an HTTPS/);
  console.log('capacity TLS smoke: trusted CA succeeds; untrusted CA, wrong hostname and plaintext CA option rejected');
} finally {
  if (server) {
    server.closeAllConnections();
    await new Promise((done) => server.close(done));
  }
  rmSync(directory, { recursive: true, force: true });
}
