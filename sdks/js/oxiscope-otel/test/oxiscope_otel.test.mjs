import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import {
  OxiscopeSpanProcessor,
  annotateGraphqlSpan,
  createOxiscopeFetchHandler,
  createOxiscopeWebHandler,
  createSentrySplitTransport,
  extractInAppStack,
  inferSpanCategory,
  parseStackFrame,
  withOxiscopeSegment,
} from "../index.mjs";

function makeFakeSpan({ name, kind = 0, attributes = {} }) {
  const attrs = { ...attributes };
  return {
    name,
    kind,
    attributes: attrs,
    setAttribute(k, v) {
      attrs[k] = v;
    },
  };
}

test("extractInAppStack strips node_modules, webpack prefixes, and appRoot", () => {
  const sampleStack = [
    "Error: capture",
    "    at OxiscopeSpanProcessor.onStart (file:///srv/app/node_modules/oxiscope-otel/index.mjs:110:12)",
    "    at Tracer.startSpan (/srv/app/node_modules/@opentelemetry/sdk-trace-base/build/src/Tracer.js:88:19)",
    "    at syncWarehouseInventory (webpack-internal:///(rsc)/./app/api/otlp-sync/route.ts:24:11)",
    "    at POST (/srv/app/app/api/otlp-sync/route.ts:61:15)",
    "    at processTicksAndRejections (node:internal/process/task_queues:95:5)",
  ].join("\n");

  const frames = extractInAppStack({
    appRoot: "/srv/app",
    stackOverride: sampleStack,
  });

  assert.deepEqual(frames, [
    "app/api/otlp-sync/route.ts:24 in syncWarehouseInventory",
    "app/api/otlp-sync/route.ts:61 in POST",
  ]);
  assert.deepEqual(parseStackFrame(frames[0]), {
    filepath: "app/api/otlp-sync/route.ts",
    lineno: 24,
    functionName: "syncWarehouseInventory",
  });
});

test("OxiscopeSpanProcessor enriches DB, HTTP client, and Next.js RSC spans onStart", async () => {
  const proc = new OxiscopeSpanProcessor({ appRoot: process.cwd() });

  const dbSpan = makeFakeSpan({
    name: "SELECT inventory",
    kind: 2,
    attributes: { "db.system": "postgresql" },
  });
  (function fetchRowsFromService() {
    proc.onStart(dbSpan, null);
  })();

  assert.equal(dbSpan.attributes["oxiscope.category"], "db");
  assert.ok(dbSpan.attributes["code.stacktrace"].includes("fetchRowsFromService"));
  assert.ok(dbSpan.attributes["code.filepath"].includes("oxiscope_otel.test.mjs"));
  assert.ok(!dbSpan.attributes["code.stacktrace"].includes("oxiscope-otel/index.mjs"));

  const rscSpan = makeFakeSpan({
    name: "render ProductGrid",
    kind: 0,
    attributes: { "next.span_type": "AppRender.fetch", "next.route": "/products/[id]" },
  });
  proc.onStart(rscSpan, null);
  assert.equal(rscSpan.attributes["oxiscope.category"], "view");
  assert.equal(rscSpan.attributes["http.route"], "/products/[id]");
  assert.equal(rscSpan.attributes["code.stacktrace"], undefined);

  const clientSpan = makeFakeSpan({
    name: "POST https://api.stripe.com/v1/charges",
    kind: 2,
    attributes: { "http.request.method": "POST" },
  });
  assert.equal(inferSpanCategory(clientSpan), "http");

  withOxiscopeSegment(rscSpan, "rsc");
  annotateGraphqlSpan(rscSpan, { operationName: "GetCatalog", document: "query GetCatalog { id }" });
  assert.equal(rscSpan.attributes["oxiscope.segment"], "rsc");
  assert.equal(rscSpan.attributes["graphql.operation.name"], "GetCatalog");

  await proc.forceFlush();
  await proc.shutdown();
});

test("OxiscopeSpanProcessor skips disabled instances, non-recording spans, and supports db.system.name", () => {
  const originalEnv = process.env.OXISCOPE_ENABLED;
  try {
    process.env.OXISCOPE_ENABLED = "false";
    const envDisabledProc = new OxiscopeSpanProcessor({ appRoot: process.cwd() });
    const dbSpanA = makeFakeSpan({
      name: "SELECT 1",
      kind: 2,
      attributes: { "db.system.name": "postgresql" },
    });
    envDisabledProc.onStart(dbSpanA, null);
    assert.equal(dbSpanA.attributes["oxiscope.category"], undefined);
    assert.equal(dbSpanA.attributes["code.stacktrace"], undefined);

    delete process.env.OXISCOPE_ENABLED;
    const proc = new OxiscopeSpanProcessor({ appRoot: process.cwd() });
    const nonRecording = {
      ...makeFakeSpan({ name: "SELECT 2", kind: 2, attributes: { "db.system": "postgresql" } }),
      isRecording: () => false,
    };
    proc.onStart(nonRecording, null);
    assert.equal(nonRecording.attributes["oxiscope.category"], undefined);
    assert.equal(nonRecording.attributes["code.stacktrace"], undefined);

    const semconvV125 = makeFakeSpan({
      name: "SELECT 3",
      kind: 2,
      attributes: { "db.system.name": "postgresql" },
    });
    proc.onStart(semconvV125, null);
    assert.equal(semconvV125.attributes["oxiscope.category"], "db");
    assert.ok(semconvV125.attributes["code.stacktrace"].length > 0);
  } finally {
    if (originalEnv === undefined) delete process.env.OXISCOPE_ENABLED;
    else process.env.OXISCOPE_ENABLED = originalEnv;
  }
});

test("createSentrySplitTransport splits APM to Oxiscope, isolates failures, and thins upstream", async () => {
  const upstreamEnvelopes = [];
  const oxiRequests = [];
  let failOxi = false;

  const transport = createSentrySplitTransport({
    oxiscopeDsn: "http://oxikey@oxi.local:8080/1",
    upstreamTracesSampleRate: 0.05,
    upstreamTransport: {
      async send(env) {
        upstreamEnvelopes.push(env);
        return { statusCode: 200 };
      },
    },
    async fetchImpl(url, init) {
      if (failOxi) throw new Error("connect ECONNREFUSED");
      oxiRequests.push({ url, init });
      return { ok: true, status: 200 };
    },
  });

  // 1. High sample_rand drops transaction upstream while keeping error untouched and sending APM to Oxiscope.
  await transport.send([
    { dsn: "https://up@sentry.io/42", trace: { sample_rate: "0.5", sample_rand: "0.4" } },
    [
      [{ type: "transaction" }, { event_id: "tx1" }],
      [{ type: "event" }, { event_id: "err1" }],
    ],
  ]);
  await transport.flush();

  assert.equal(oxiRequests.length, 1);
  assert.equal(oxiRequests[0].url, "http://oxi.local:8080/api/1/envelope/");
  assert.match(oxiRequests[0].init.body, /"type":"transaction"/);
  assert.doesNotMatch(oxiRequests[0].init.body, /"type":"event"/);
  assert.equal(upstreamEnvelopes.length, 1);
  assert.deepEqual(
    upstreamEnvelopes[0][1].map(([h]) => h.type),
    ["event"]
  );

  // 2. Low sample_rand retains transaction upstream and rewrites sample_rate.
  await transport.send([
    { dsn: "https://up@sentry.io/42", trace: { sample_rate: "0.5", sample_rand: "0.01" } },
    [[{ type: "transaction" }, { event_id: "tx2" }]],
  ]);
  await transport.flush();
  assert.equal(upstreamEnvelopes.length, 2);
  assert.equal(upstreamEnvelopes[1][0].trace.sample_rate, "0.05");

  // 3. Oxiscope network error increments dropped/failed without failing send().
  failOxi = true;
  await transport.send([
    { dsn: "https://up@sentry.io/42" },
    [[{ type: "event" }, { event_id: "err2" }]],
  ]);
  await transport.send([
    { dsn: "https://up@sentry.io/42" },
    [[{ type: "transaction" }, { event_id: "tx3" }]],
  ]);
  await transport.flush();
  const st = transport.getStats();
  assert.equal(st.sent, 2);
  assert.equal(st.failed, 1);
  assert.equal(st.dropped, 1);
  assert.equal(st.upstreamForwardedTransactions, 1);
  assert.equal(st.upstreamDroppedTransactions, 2);
});

test("createSentrySplitTransport passes transaction to upstreamTracesSampleRate and formats tiny decimal rates", async () => {
  const upstreamEnvelopes = [];
  const oxiRequests = [];
  const seenArgs = [];

  const transport = createSentrySplitTransport({
    oxiscopeDsn: "http://oxikey@oxi.local:8080/1",
    upstreamTracesSampleRate(headers, transaction) {
      seenArgs.push({
        sdkRate: headers?.trace?.sample_rate,
        op: transaction?.contexts?.trace?.op,
        tx: transaction?.transaction,
      });
      if (transaction?.contexts?.trace?.op === "queue.process") {
        return 0;
      }
      const sdkRate = headers?.trace?.sample_rate != null ? Number(headers.trace.sample_rate) : 1;
      return sdkRate * 0.0001;
    },
    upstreamTransport: {
      async send(env) {
        upstreamEnvelopes.push(env);
        return { statusCode: 200 };
      },
    },
    async fetchImpl(url, init) {
      oxiRequests.push({ url, init });
      return { ok: true, status: 200 };
    },
  });

  // 1. Job transaction excluded upstream via transaction.contexts.trace.op, still sent to Oxiscope.
  await transport.send([
    { dsn: "https://up@sentry.io/42", trace: { sample_rate: "1.0", sample_rand: "0.00001" } },
    [
      [
        { type: "transaction" },
        { transaction: "HardWorker", contexts: { trace: { op: "queue.process" } } },
      ],
    ],
  ]);

  // 2. Web request encoded as JSON string payload gets proportional share 0.5 * 0.0001 = "0.00005".
  await transport.send([
    { dsn: "https://up@sentry.io/42", trace: { sample_rate: "0.5", sample_rand: "0.00001" } },
    [
      [
        { type: "transaction" },
        JSON.stringify({
          transaction: "GET /orders",
          contexts: { trace: { op: "http.server" } },
        }),
      ],
    ],
  ]);

  // 3. Error-only envelope does not invoke upstreamTracesSampleRate.
  await transport.send([
    { dsn: "https://up@sentry.io/42" },
    [[{ type: "event" }, { event_id: "err3" }]],
  ]);

  await transport.flush();
  assert.equal(oxiRequests.length, 2);
  assert.equal(seenArgs.length, 2);
  assert.deepEqual(seenArgs[0], { sdkRate: "1.0", op: "queue.process", tx: "HardWorker" });
  assert.deepEqual(seenArgs[1], { sdkRate: "0.5", op: "http.server", tx: "GET /orders" });
  assert.equal(upstreamEnvelopes.length, 2);
  assert.equal(upstreamEnvelopes[0][0].trace.sample_rate, "0.00005");
  assert.deepEqual(
    upstreamEnvelopes[1][1].map(([h]) => h.type),
    ["event"]
  );
});

test("createOxiscopeFetchHandler & createOxiscopeWebHandler proxy UI/API safely and strip ingest keys", async () => {
  const upstream = http.createServer((req, res) => {
    const reqUrl = new URL(req.url, "http://127.0.0.1");
    if (reqUrl.pathname === "/ui/") {
      res.writeHead(200, { "content-type": "text/html; charset=utf-8" });
      res.end(
        '<!doctype html><html><head><link rel="manifest" href="/ui/manifest.webmanifest"><script id="nsh-app">{"wasm":"/ui/nsh.wasm","base":"/ui/"}</script></head><body>UI</body></html>',
      );
      return;
    }
    if (reqUrl.pathname === "/ui/nsh.wasm") {
      res.writeHead(200, { "content-type": "application/wasm" });
      res.end(Buffer.from("\0asm"));
      return;
    }
    if (reqUrl.pathname === "/api/v1/projects") {
      if (req.headers.authorization !== "Bearer secret-tok") {
        res.writeHead(401, { "content-type": "application/json" });
        res.end('{"error":"unauthorized"}');
        return;
      }
      res.writeHead(200, { "content-type": "application/json" });
      res.end('{"items":[{"id":1,"slug":"default","name":"Default","ingest_key":"secret-ingest-key"}]}');
      return;
    }
    if (req.method === "PATCH" && reqUrl.pathname === "/api/v1/issues/iss_1") {
      const chunks = [];
      req.on("data", (c) => chunks.push(c));
      req.on("end", () => {
        res.writeHead(200, { "content-type": "application/json" });
        res.end(Buffer.concat(chunks));
      });
      return;
    }
    res.writeHead(404, { "content-type": "application/json" });
    res.end('{"error":"not found"}');
  });

  await new Promise((resolve) => upstream.listen(0, "127.0.0.1", resolve));
  const addr = upstream.address();
  const baseUrl = `http://127.0.0.1:${addr.port}`;

  try {
    const fetchHandler = createOxiscopeFetchHandler({
      url: baseUrl,
      apiToken: "secret-tok",
      basePath: "/oxiscope",
    });

    // 1. HTML rewriting & proxyAuth injection
    const idxRes = await fetchHandler(new Request("https://app.example.com/oxiscope"));
    assert.equal(idxRes.status, 200);
    assert.equal(idxRes.headers.get("cache-control"), "no-store");
    const html = await idxRes.text();
    assert.ok(html.includes('href="/oxiscope/ui/manifest.webmanifest"'));
    assert.ok(html.includes('"base":"/oxiscope/ui/"'));
    assert.ok(
      html.includes(
        '<script type="application/json" id="nsh-params">{"apiBase":"/oxiscope","proxyAuth":true,"allowWrites":false}</script>',
      ),
    );

    // 2. UI asset proxy & traversal protection
    const wasmRes = await fetchHandler(new Request("https://app.example.com/oxiscope/ui/nsh.wasm"));
    assert.equal(wasmRes.status, 200);
    assert.equal(wasmRes.headers.get("content-type"), "application/wasm");
    const travRes = await fetchHandler(new Request("https://app.example.com/oxiscope/ui/..%5csecret"));
    assert.equal(travRes.status, 400);
    const dotNormRes = await fetchHandler(new Request("https://app.example.com/oxiscope/ui/%2e%2e/secret"));
    assert.equal(dotNormRes.status, 404);

    // 3. Projects allow-list injects server Bearer & strips ingest_key
    const projRes = await fetchHandler(new Request("https://app.example.com/oxiscope/api/v1/projects"));
    assert.equal(projRes.status, 200);
    const projText = await projRes.text();
    assert.ok(!projText.includes("secret-ingest-key"));

    // 4. Disallowed routes (/mcp, ingest, writes when allowWrites=false)
    for (const blocked of ["/oxiscope/mcp", "/oxiscope/v1/traces", "/oxiscope/api/1/envelope/"]) {
      const r = await fetchHandler(new Request(`https://app.example.com${blocked}`));
      assert.equal(r.status, 404);
    }
    const deniedPatch = await fetchHandler(
      new Request("https://app.example.com/oxiscope/api/v1/issues/iss_1", {
        method: "PATCH",
        headers: { "content-type": "application/json" },
        body: '{"status":"resolved"}',
      }),
    );
    assert.equal(deniedPatch.status, 403);

    // 5. Express-style Node middleware adapter (req.baseUrl) & allowWrites + CSRF
    const nodeHandler = createOxiscopeWebHandler({
      url: baseUrl,
      apiToken: "secret-tok",
      allowWrites: true,
    });
    const hostSrv = http.createServer((req, res) => {
      if (req.url === "/oxiscope" || req.url.startsWith("/oxiscope/")) {
        req.baseUrl = "/oxiscope";
        req.url = req.url.slice("/oxiscope".length) || "/";
      }
      nodeHandler(req, res);
    });
    await new Promise((resolve) => hostSrv.listen(0, "127.0.0.1", resolve));
    const hAddr = hostSrv.address();
    const hBase = `http://127.0.0.1:${hAddr.port}`;
    try {
      const hProj = await fetch(`${hBase}/oxiscope/api/v1/projects`);
      assert.equal(hProj.status, 200);
      assert.ok(!(await hProj.text()).includes("secret-ingest-key"));

      const csrfBlocked = await fetch(`${hBase}/oxiscope/api/v1/issues/iss_1`, {
        method: "PATCH",
        headers: {
          "content-type": "application/json",
          origin: "https://evil.example",
        },
        body: '{"status":"resolved"}',
      });
      assert.equal(csrfBlocked.status, 403);

      const csrfAllowed = await fetch(`${hBase}/oxiscope/api/v1/issues/iss_1`, {
        method: "PATCH",
        headers: {
          "content-type": "application/json",
          "sec-fetch-site": "same-origin",
          origin: hBase,
        },
        body: '{"status":"resolved"}',
      });
      assert.equal(csrfAllowed.status, 200);
      assert.equal(await csrfAllowed.text(), '{"status":"resolved"}');
    } finally {
      await new Promise((resolve) => hostSrv.close(resolve));
    }

    // 6. Unreachable upstream returns 503 cleanly without leaking token
    const downHandler = createOxiscopeFetchHandler({
      url: "http://127.0.0.1:1",
      apiToken: "secret-tok",
      basePath: "/oxiscope",
      timeoutMs: 300,
    });
    const downRes = await downHandler(new Request("https://app.example.com/oxiscope"));
    assert.equal(downRes.status, 503);
    assert.ok(!(await downRes.text()).includes("secret-tok"));
  } finally {
    await new Promise((resolve) => upstream.close(resolve));
  }
});
