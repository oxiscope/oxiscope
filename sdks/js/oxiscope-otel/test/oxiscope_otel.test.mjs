import test from "node:test";
import assert from "node:assert/strict";
import {
  OxiscopeSpanProcessor,
  annotateGraphqlSpan,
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
