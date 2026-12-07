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
- Optional `createSentrySplitTransport({ oxiscopeDsn, upstreamTransport, upstreamTracesSampleRate })` for parallel Sentry APM evaluation without re-pointing the primary DSN

Set `OXISCOPE_ENABLED=false` (or pass `{ enabled: false }` to `OxiscopeSpanProcessor`) to make the processor a no-op; non-recording spans (`span.isRecording() === false`) are also skipped before stack capture.
