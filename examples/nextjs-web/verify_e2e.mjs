import { spawn, execFileSync } from "node:child_process";
import fs from "node:fs";
import http from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";

const HERE = path.dirname(fileURLToPath(import.meta.url));
const ROOT = path.resolve(HERE, "../..");

function findBinary(name, crate) {
  const envKey = `${name.toUpperCase()}_BIN`;
  if (process.env[envKey]) return process.env[envKey];
  const rel = path.join(ROOT, `target/release/${name}`);
  const dbg = path.join(ROOT, `target/debug/${name}`);
  if (fs.existsSync(dbg) && (!fs.existsSync(rel) || fs.statSync(dbg).mtimeMs >= fs.statSync(rel).mtimeMs)) {
    return dbg;
  }
  if (fs.existsSync(rel)) return rel;
  if (crate) {
    execFileSync("cargo", ["build", "--locked", "-p", crate], { cwd: ROOT, stdio: "inherit" });
    return dbg;
  }
  throw new Error(`${name} binary not found`);
}

function freePort() {
  return new Promise((resolve, reject) => {
    const srv = net.createServer();
    srv.listen(0, "127.0.0.1", () => {
      const addr = srv.address();
      srv.close(() => resolve(addr.port));
    });
    srv.on("error", reject);
  });
}

async function apiJson(url, { method = "GET", token, body } = {}) {
  const headers = {};
  if (token) headers["Authorization"] = `Bearer ${token}`;
  if (body) headers["Content-Type"] = "application/json";
  const res = await fetch(url, {
    method,
    headers,
    body: body ? JSON.stringify(body) : undefined,
  });
  const text = await res.text();
  if (!res.ok) throw new Error(`HTTP ${res.status} ${method} ${url}: ${text}`);
  return JSON.parse(text);
}

function assert(cond, msg) {
  if (!cond) throw new Error(`Assertion failed: ${msg}`);
}

async function waitFor(fn, timeoutMs = 15000, msg = "condition timed out") {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (await fn()) return;
    await new Promise((r) => setTimeout(r, 50));
  }
  throw new Error(msg);
}

const bin = findBinary("oxiscope", "oxi-server");
const oxiBin = findBinary("oxi", "oxi-cli");
const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "oxiscope-nextjs-e2e-"));
const dataDir = path.join(tmpDir, "oxi-data");
const cliCfgDir = path.join(tmpDir, "oxi-cfg");
const oxiPort = await freePort();
const nextPort = await freePort();
const webhookPort = await freePort();
const oxiBase = `http://127.0.0.1:${oxiPort}`;
const nextBase = `http://127.0.0.1:${nextPort}`;

const alerts = [];
const webhookSrv = http.createServer((req, res) => {
  let buf = "";
  req.on("data", (c) => (buf += c));
  req.on("end", () => {
    try {
      alerts.push(JSON.parse(buf));
    } catch {}
    res.writeHead(200);
    res.end("ok");
  });
});
await new Promise((r) => webhookSrv.listen(webhookPort, "127.0.0.1", r));

let oxiProc;
let nextProc;
let browser;

try {
  const cfg = JSON.parse(
    execFileSync(bin, ["--data-dir", dataDir, "--port", String(oxiPort), "--base-url", oxiBase, "config"], {
      encoding: "utf8",
    })
  );
  const apiToken = cfg.api_token;
  const proj = JSON.parse(
    execFileSync(
      bin,
      ["--data-dir", dataDir, "--port", String(oxiPort), "--base-url", oxiBase, "project-create", "nextjs-web", "--name", "Next.js Web"],
      { encoding: "utf8" }
    )
  );
  const projectId = proj.project.id;
  const ingestKey = proj.project.ingest_key;
  const dsn = proj.dsn;
  console.log(`Created project ${projectId} DSN: ${dsn}`);

  oxiProc = spawn(
    bin,
    [
      "--data-dir",
      dataDir,
      "--host",
      "127.0.0.1",
      "--port",
      String(oxiPort),
      "serve",
      "--apm-flush-ms",
      "200",
      "--alert-webhook-url",
      `http://127.0.0.1:${webhookPort}/hook`,
    ],
    { stdio: ["ignore", "pipe", "pipe"] }
  );
  await waitFor(async () => {
    try {
      const r = await fetch(`${oxiBase}/health/ready`);
      return r.ok;
    } catch {
      return false;
    }
  }, 15000, "Oxiscope failed readiness");

  if (!fs.existsSync(path.join(HERE, ".next/BUILD_ID"))) {
    console.log("Building Next.js App Router bundle...");
    execFileSync("npx", ["next", "build"], { cwd: HERE, stdio: "inherit" });
  }

  nextProc = spawn("npx", ["next", "start", "-H", "127.0.0.1", "-p", String(nextPort)], {
    cwd: HERE,
    env: {
      ...process.env,
      NODE_ENV: "production",
      SENTRY_DSN: dsn,
      OXISCOPE_URL: oxiBase,
      OXISCOPE_INGEST_KEY: ingestKey,
      OXISCOPE_PROJECT_ID: String(projectId),
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  await waitFor(async () => {
    try {
      const r = await fetch(`${nextBase}/`);
      return r.ok;
    } catch {
      return false;
    }
  }, 20000, "Next.js server failed readiness");
  console.log(`Next.js running at ${nextBase}`);

  // 1. Browser E2E via Playwright -> @sentry/browser -> /monitoring tunnel -> Oxiscope /api/tunnel
  browser = await chromium.launch({ headless: true });
  const page = await browser.newPage();
  await page.goto(`${nextBase}/`, { waitUntil: "networkidle" });
  await page.waitForSelector('[data-testid="probe-status"]');
  await waitFor(async () => {
    const txt = await page.textContent('[data-testid="probe-status"]');
    return txt === "ready";
  }, 10000, "Browser Sentry probe failed to initialize");
  await page.click("#run-probe");
  await waitFor(async () => {
    const txt = await page.textContent('[data-testid="probe-status"]');
    return txt === "flushed";
  }, 10000, "Browser Sentry probe failed to flush");
  await browser.close();
  browser = null;

  // 2. Server-side Sentry SSR/Route Handlers (N+1 + linked trace/error checkout)
  const ordersRes = await fetch(`${nextBase}/api/orders`);
  assert(ordersRes.ok, `GET /api/orders failed: ${ordersRes.status}`);

  const checkoutFailRes = await fetch(`${nextBase}/api/checkout?fail=1`, { method: "POST" });
  assert(checkoutFailRes.status === 500, `Expected 500 on /api/checkout?fail=1, got ${checkoutFailRes.status}`);
  const checkoutBody = await checkoutFailRes.json();

  // 3. Native OpenTelemetry OTLP Protobuf + JSON export via Next.js Route Handler
  const otlpRes = await fetch(`${nextBase}/api/otlp-sync`, { method: "POST" });
  assert(otlpRes.ok, `POST /api/otlp-sync failed: ${otlpRes.status}`);
  const otlpBody = await otlpRes.json();
  console.log("OTLP exported traceIds:", otlpBody);

  // Flush & wait for indexing
  await waitFor(async () => {
    const q = await apiJson(`${oxiBase}/api/v1/queue`, { token: apiToken });
    return q.pending_events === 0 && q.indexed_events >= 3;
  }, 15000, "Error inbox failed to drain Next.js + Browser + OTel events");
  const flushStats = await apiJson(`${oxiBase}/api/v1/apm/flush`, { method: "POST", token: apiToken });
  console.log("APM flush stats:", flushStats);

  // Assertions against Oxiscope API
  const endpoints = await apiJson(`${oxiBase}/api/v1/apm/endpoints?project_id=${projectId}&limit=50`, { token: apiToken });
  const txNames = endpoints.items.map((i) => i.transaction);
  console.log("Next.js + OTLP endpoints:", endpoints.items.map((i) => `${i.transaction} [${i.op} | ${i.platform}]`));
  assert(txNames.includes("GET /api/orders"), `Missing GET /api/orders in ${txNames}`);
  assert(txNames.includes("POST /api/checkout"), `Missing POST /api/checkout in ${txNames}`);
  assert(txNames.includes("POST /api/otlp-sync"), `Missing OTLP proto POST /api/otlp-sync in ${txNames}`);
  assert(txNames.includes("GET /api/otlp-health"), `Missing OTLP JSON GET /api/otlp-health in ${txNames}`);

  const browserEndpoints = await apiJson(
    `${oxiBase}/api/v1/apm/endpoints?project_id=${projectId}&op_class=browser&limit=50`,
    { token: apiToken }
  );
  assert(browserEndpoints.items.length >= 1, `Expected browser op_class=browser endpoint via tunnel; got ${JSON.stringify(browserEndpoints)}`);
  console.log("Browser tunnel endpoints:", browserEndpoints.items.map((i) => `${i.transaction} (${i.op}, ${i.platform})`));

  const otlpTrace = await apiJson(`${oxiBase}/api/v1/apm/traces/${otlpBody.protoTraceId}`, { token: apiToken });
  assert(otlpTrace.has_n_plus_one === true, "Expected OTLP trace N+1 SQL detected");
  assert(otlpTrace.linked_errors.length >= 1, "Expected OTLP recordException linked error on trace");
  console.log("OTLP Protobuf trace + linked exception verified:", otlpTrace.linked_errors[0].title);

  const checkoutTrace = await apiJson(`${oxiBase}/api/v1/apm/traces/${checkoutBody.traceId}`, { token: apiToken });
  assert(checkoutTrace.linked_errors.length >= 1, "Expected Sentry NextCheckoutError linked on trace");

  const releases = await apiJson(`${oxiBase}/api/v1/releases?project_id=${projectId}`, { token: apiToken });
  const rel = releases.items.find((r) => r.release === "nextjs-web@1.0.0");
  assert(rel && rel.total_sessions >= 1, `Expected nextjs-web@1.0.0 browser session in releases: ${JSON.stringify(releases)}`);
  console.log(`Release Health verified: ${rel.release} sessions=${rel.total_sessions}`);

  const perfIssues = await apiJson(`${oxiBase}/api/v1/issues?project_id=${projectId}&category=performance`, { token: apiToken });
  assert(perfIssues.items.length >= 1, "Expected N+1 performance issue for Next.js/OTLP");

  // Issue regression lifecycle + webhook alert verification
  const errIssues = await apiJson(`${oxiBase}/api/v1/issues?project_id=${projectId}&category=error`, { token: apiToken });
  const checkoutIssue = errIssues.items.find((i) => i.title.includes("NextCheckoutError"));
  assert(checkoutIssue, `Missing NextCheckoutError issue in ${JSON.stringify(errIssues)}`);
  assert(errIssues.items.some((i) => i.title.includes("NextClientHydrationError")), "Missing browser NextClientHydrationError issue");

  const resolved = await apiJson(`${oxiBase}/api/v1/issues/${checkoutIssue.id}`, {
    method: "PATCH",
    token: apiToken,
    body: { status: "resolved" },
  });
  assert(resolved.status === "resolved", "Failed to resolve NextCheckoutError");

  const qBeforeReopen = await apiJson(`${oxiBase}/api/v1/queue`, { token: apiToken });
  await fetch(`${nextBase}/api/checkout?fail=1&ref=2`, { method: "POST" });
  await waitFor(async () => {
    const q = await apiJson(`${oxiBase}/api/v1/queue`, { token: apiToken });
    return q.pending_events === 0 && q.indexed_events > qBeforeReopen.indexed_events;
  }, 10000, "Second checkout error did not reach Oxiscope");
  const reopened = await apiJson(`${oxiBase}/api/v1/issues/${checkoutIssue.id}`, { token: apiToken });
  assert(reopened.status === "unresolved" && reopened.regression_count >= 1, `Expected regression reopen: ${JSON.stringify(reopened)}`);
  await waitFor(() => alerts.some((a) => a.event === "issue.regression"), 5000, "Missing issue.regression webhook");
  // 4. Native OTLP /v1/logs JSON ingestion + Agent CLI (`oxi`) cross-signal verification
  const nowNs = BigInt(Date.now()) * 1_000_000n;
  const otlpLogsRes = await fetch(`${oxiBase}/v1/logs`, {
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      Authorization: `Bearer ${ingestKey}`,
    },
    body: JSON.stringify({
      resourceLogs: [
        {
          resource: {
            attributes: [
              { key: "service.name", value: { stringValue: "nextjs-web" } },
              { key: "deployment.environment.name", value: { stringValue: "production" } },
            ],
          },
          scopeLogs: [
            {
              logRecords: [
                {
                  timeUnixNano: nowNs.toString(),
                  severityNumber: 17,
                  severityText: "ERROR",
                  body: { stringValue: "OTLP batch sync aborted on order 9102" },
                  traceId: otlpBody.protoTraceId,
                },
                {
                  timeUnixNano: (nowNs + 5_000_000n).toString(),
                  severityNumber: 13,
                  severityText: "WARN",
                  body: { stringValue: "Stripe checkout slow call 820ms" },
                  traceId: checkoutBody.traceId,
                },
              ],
            },
          ],
        },
      ],
    }),
  });
  assert(otlpLogsRes.ok, `POST /v1/logs failed: ${otlpLogsRes.status}`);

  const runOxi = (args) =>
    execFileSync(oxiBin, args, {
      encoding: "utf8",
      env: { ...process.env, OXISCOPE_CONFIG_DIR: cliCfgDir, OXISCOPE_URL: oxiBase, OXISCOPE_API_TOKEN: apiToken },
    });

  runOxi(["flush"]);
  const otlpTraceLogs = JSON.parse(runOxi(["logs", "query", "--project", String(projectId), "--trace-id", otlpBody.protoTraceId]));
  assert(otlpTraceLogs.items.length >= 1, `Expected OTLP log correlated by protoTraceId; got ${JSON.stringify(otlpTraceLogs)}`);
  const logStats = JSON.parse(runOxi(["logs", "stats", "--project", String(projectId)]));
  assert(logStats.total_logs >= 2 && logStats.error_logs >= 1, `Expected log stats >= 2; got ${JSON.stringify(logStats)}`);
  const diagOut = JSON.parse(runOxi(["diagnose", "--project", String(projectId)]));
  assert(diagOut.health_status !== "healthy" && diagOut.findings.length >= 1, "Expected oxi diagnose findings for Next.js");
  console.log("Agent CLI (`oxi`) + OTLP /v1/logs verified:", diagOut.summary);

  console.log("ALL NEXT.JS + BROWSER TUNNEL + OTLP + PLAYWRIGHT E2E ASSERTIONS PASSED!");
} finally {
  if (browser) await browser.close().catch(() => {});
  if (nextProc) nextProc.kill("SIGTERM");
  if (oxiProc) oxiProc.kill("SIGTERM");
  webhookSrv.close();
  fs.rmSync(tmpDir, { recursive: true, force: true });
}
