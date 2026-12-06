import { NextResponse } from "next/server";
import { SpanKind, SpanStatusCode, Tracer, context, trace } from "@opentelemetry/api";
import { resourceFromAttributes } from "@opentelemetry/resources";
import { BasicTracerProvider, BatchSpanProcessor } from "@opentelemetry/sdk-trace-base";
import { OTLPTraceExporter as OtlpProtoExporter } from "@opentelemetry/exporter-trace-otlp-proto";
import { OTLPTraceExporter as OtlpJsonExporter } from "@opentelemetry/exporter-trace-otlp-http";
import { OxiscopeSpanProcessor } from "@oxiscope/otel";

async function syncWarehouseInventory(protoTracer: Tracer, parentCtx: ReturnType<typeof context.active>) {
  for (let i = 1; i <= 6; i++) {
    const dbSpan = protoTracer.startSpan(
      "SELECT inventory",
      {
        kind: SpanKind.CLIENT,
        attributes: {
          "db.system": "postgresql",
          "db.query.text": `SELECT "inventory".* FROM "inventory" WHERE "sku_id" = ${i}`,
        },
      },
      parentCtx
    );
    await new Promise((r) => setTimeout(r, 1));
    dbSpan.end();
  }
}

export async function POST() {
  const oxiscopeUrl = process.env.OXISCOPE_URL;
  const ingestKey = process.env.OXISCOPE_INGEST_KEY;
  const projectId = process.env.OXISCOPE_PROJECT_ID || "1";
  if (!oxiscopeUrl || !ingestKey) {
    return NextResponse.json({ error: "OXISCOPE_URL / OXISCOPE_INGEST_KEY required" }, { status: 500 });
  }

  const res = resourceFromAttributes({
    "service.name": "nextjs-web",
    "service.version": "nextjs-web@1.0.0",
    "deployment.environment.name": "production",
    "telemetry.sdk.language": "nodejs",
  });

  // 1. Export via native binary Protobuf to /v1/traces using Bearer ingestKey
  const protoExporter = new OtlpProtoExporter({
    url: `${oxiscopeUrl}/v1/traces`,
    headers: { Authorization: `Bearer ${ingestKey}` },
  });
  const protoProvider = new BasicTracerProvider({
    resource: res,
    spanProcessors: [
      new OxiscopeSpanProcessor({ appRoot: process.cwd() }),
      new BatchSpanProcessor(protoExporter),
    ],
  });
  const protoTracer = protoProvider.getTracer("nextjs-web-otlp-proto");
  const parentSpan = protoTracer.startSpan("POST /api/otlp-sync", {
    kind: SpanKind.SERVER,
    attributes: { "http.request.method": "POST", "http.route": "/api/otlp-sync" },
  });
  const parentCtx = trace.setSpan(context.active(), parentSpan);
  const protoTraceId = parentSpan.spanContext().traceId;

  await syncWarehouseInventory(protoTracer, parentCtx);
  parentSpan.recordException(new Error("OtelSyncTimeout: upstream warehouse locked"));
  parentSpan.setStatus({ code: SpanStatusCode.ERROR, message: "warehouse timeout" });
  parentSpan.end();
  await protoProvider.forceFlush();
  await protoProvider.shutdown();

  // 2. Export via OTLP JSON to /api/{project}/otlp/v1/traces using x-oxiscope-key
  const jsonExporter = new OtlpJsonExporter({
    url: `${oxiscopeUrl}/api/${projectId}/otlp/v1/traces`,
    headers: { "x-oxiscope-key": ingestKey },
  });
  const jsonProvider = new BasicTracerProvider({
    resource: res,
    spanProcessors: [new BatchSpanProcessor(jsonExporter)],
  });
  const jsonTracer = jsonProvider.getTracer("nextjs-web-otlp-json");
  const jsonSpan = jsonTracer.startSpan("GET /api/otlp-health", {
    kind: SpanKind.SERVER,
    attributes: { "http.request.method": "GET", "http.route": "/api/otlp-health" },
  });
  await new Promise((r) => setTimeout(r, 2));
  jsonSpan.end();
  const jsonTraceId = jsonSpan.spanContext().traceId;
  await jsonProvider.forceFlush();
  await jsonProvider.shutdown();

  return NextResponse.json({ protoTraceId, jsonTraceId });
}
