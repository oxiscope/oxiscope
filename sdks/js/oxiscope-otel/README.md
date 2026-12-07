# @oxiscope/otel

Thin zero-dependency OpenTelemetry `SpanProcessor` enricher for [Oxiscope](https://github.com/oxiscope/oxiscope) (Node.js, Next.js App Router, Vercel).

## Usage

```js
import { BasicTracerProvider, BatchSpanProcessor } from "@opentelemetry/sdk-trace-base";
import { OTLPTraceExporter } from "@opentelemetry/exporter-trace-otlp-http";
import { OxiscopeSpanProcessor } from "@oxiscope/otel";

const provider = new BasicTracerProvider({
  spanProcessors: [
    new OxiscopeSpanProcessor({ appRoot: process.cwd() }),
    new BatchSpanProcessor(new OTLPTraceExporter({ url: `${oxiscopeUrl}/v1/traces` })),
  ],
});
```

Automatically attaches:
- Clean multi-frame `in_app` V8 `code.stacktrace` (+ `code.filepath` / `code.lineno` / `code.function`) on DB/HTTP/cache spans, stripping `node_modules/`, `.next/`, `node:internal`, and SDK internals
- Canonical `oxiscope.category` (`db`, `cache`, `http`, `view`, `mw`, `app`)
- `next.route` promotion to standard `http.route`
- Helpers `withOxiscopeSegment(span, segment)` and `annotateGraphqlSpan(span, { operationName, document })`
- Optional `createSentrySplitTransport({ oxiscopeDsn, upstreamTransport, upstreamTracesSampleRate })` for parallel Sentry APM evaluation without re-pointing the primary DSN:
  - `upstreamTracesSampleRate` defaults to `0` (drop APM transactions upstream while keeping errors intact).
  - Passing a number acts as a flat cap (`Math.min(cap, sdkRate)`).
  - Passing a function `(headers, transaction) => number | boolean` receives both the envelope headers and the transaction payload so you can exclude specific ops (e.g. `transaction?.contexts?.trace?.op === "queue.process"`) or scale proportionally by `Number(headers?.trace?.sample_rate) * share` to preserve your primary Sentry stream unchanged.

Set `OXISCOPE_ENABLED=false` (or pass `{ enabled: false }` to `OxiscopeSpanProcessor`) to make the processor a no-op; non-recording spans (`span.isRecording() === false`) are also skipped before stack capture.

## Mountable Dashboard Proxy (Express, Fastify, Next.js)

Keep the Oxiscope server private and mount the Oxiscope Studio dashboard behind your application's authentication:

```js
// Express / Connect
import express from "express";
import { createOxiscopeWebHandler } from "@oxiscope/otel";

app.use("/oxiscope", requireAdmin, createOxiscopeWebHandler());
```

```ts
// Next.js App Router: app/admin/oxiscope/[[...path]]/route.ts
import { createOxiscopeFetchHandler } from "@oxiscope/otel";

const handler = createOxiscopeFetchHandler({ basePath: "/admin/oxiscope" });
export async function GET(req: Request) {
  await assertAdminSession();
  return handler(req);
}
```

Uses `OXISCOPE_URL` (or origin inferred from `OXISCOPE_DSN`) and `OXISCOPE_API_TOKEN` server-side so browsers never hold the API token. Read-only `GET /api/v1/*` routes only (with `ingest_key` stripped) unless `allowWrites: true` or `OXISCOPE_WEB_ALLOW_WRITES=true` is explicitly set.
