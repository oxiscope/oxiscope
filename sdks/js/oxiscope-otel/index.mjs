// Apache-2.0 - Zero-dependency OpenTelemetry SpanProcessor enricher for Oxiscope.

const DEFAULT_IGNORED_PATTERNS = [
  "/node_modules/",
  "\\node_modules\\",
  "node:",
  "internal/",
  "/.next/",
  "/@opentelemetry/",
  "/@sentry/",
  "/@oxiscope/otel/",
  "/oxiscope-otel/index.",
];

const DISABLED_VALUES = new Set(["false", "0", "no", "off"]);

function isEnabledByDefault() {
  if (typeof process === "undefined" || !process?.env) return true;
  const raw = String(process.env.OXISCOPE_ENABLED ?? "").trim().toLowerCase();
  return !raw || !DISABLED_VALUES.has(raw);
}

function safeDefaultAppRoot() {
  if (typeof process !== "undefined" && typeof process.cwd === "function") {
    return process.cwd();
  }
  return "";
}

function normalizePath(rawPath, appRoot) {
  let path = String(rawPath || "").trim();
  if (path.startsWith("file://")) {
    path = path.slice("file://".length);
  }
  path = path.replace(/^webpack-internal:\/\/\/\([^)]+\)\/\.\//, "");
  path = path.replace(/\\/g, "/");
  if (appRoot) {
    const normalizedRoot = appRoot.replace(/\\/g, "/").replace(/\/+$/, "");
    const prefix = `${normalizedRoot}/`;
    if (path.startsWith(prefix)) {
      path = path.slice(prefix.length);
    }
  }
  return path;
}

/**
 * Parse a formatted frame (`filepath:lineno in functionName`) back into parts.
 * @param {string} frame
 * @returns {{ filepath: string, lineno?: number, functionName?: string } | null}
 */
export function parseStackFrame(frame) {
  const m = String(frame || "").match(/^(.+?):(\d+)(?: in (.+))?$/);
  if (!m) return null;
  return {
    filepath: m[1],
    lineno: Number.parseInt(m[2], 10),
    functionName: m[3] ? m[3].trim() : undefined,
  };
}

/**
 * Extract cleaned V8 `in_app` stack frames for DB / HTTP / cache spans.
 * Safe in Node.js and Next.js Edge runtimes.
 */
export function extractInAppStack(options = {}) {
  const appRoot = options.appRoot ?? safeDefaultAppRoot();
  const maxFrames = options.maxFrames ?? 8;
  const ignoredPatterns = options.ignoredPatterns ?? DEFAULT_IGNORED_PATTERNS;
  const rawStack =
    options.stackOverride ?? new Error("oxiscope_stack_capture").stack ?? "";

  const frames = [];
  for (const rawLine of String(rawStack).split("\n").slice(1)) {
    const line = rawLine.trim();
    if (!line.startsWith("at ")) continue;

    let body = line.slice(3).trim();
    if (body.startsWith("async ")) {
      body = body.slice(6).trim();
    }

    let fnName = "";
    let location = body;
    const parenOpen = body.lastIndexOf(" (");
    if (parenOpen !== -1 && body.endsWith(")")) {
      fnName = body.slice(0, parenOpen).trim();
      location = body.slice(parenOpen + 2, -1).trim();
    }

    if (!location || location === "native" || location === "<anonymous>") {
      continue;
    }

    const match = location.match(/^(.+?):(\d+):(\d+)$/);
    if (!match) continue;

    const rawFile = match[1];
    const lineno = match[2];
    if (ignoredPatterns.some((pat) => rawFile.includes(pat))) {
      continue;
    }

    const relFile = normalizePath(rawFile, appRoot);
    if (!relFile || ignoredPatterns.some((pat) => relFile.includes(pat))) {
      continue;
    }

    const formatted = fnName ? `${relFile}:${lineno} in ${fnName}` : `${relFile}:${lineno}`;
    if (!frames.includes(formatted)) {
      frames.push(formatted);
    }
    if (frames.length >= maxFrames) {
      break;
    }
  }
  return frames;
}

/**
 * Infer Oxiscope's canonical span category (`mw` | `db` | `cache` | `http` | `view` | `app`).
 */
export function inferSpanCategory({ name = "", kind = 0, attributes = {} } = {}) {
  const explicit = attributes["oxiscope.category"];
  if (typeof explicit === "string" && explicit.trim()) {
    return explicit.trim().toLowerCase();
  }

  const lower = String(name).trim().toLowerCase();
  const hasDb =
    attributes["db.system"] != null ||
    attributes["db.system.name"] != null ||
    attributes["db.query.text"] != null ||
    attributes["db.statement"] != null ||
    lower.startsWith("prisma:") ||
    lower.startsWith("db.");
  if (hasDb) return "db";

  if (attributes["cache.operation"] != null || lower.startsWith("cache")) {
    return "cache";
  }

  const nextSpanType = String(attributes["next.span_type"] || "").toLowerCase();
  if (
    lower.startsWith("rsc.") ||
    lower.startsWith("nextjs.") ||
    lower.startsWith("render") ||
    nextSpanType.includes("render")
  ) {
    return "view";
  }

  if (lower.includes("middleware")) {
    return "mw";
  }

  // OTel JS SpanKind.CLIENT is 2 (avoid misclassifying SERVER=1 spans that carry http.request.method).
  const isClient = kind === 2 || String(kind).toLowerCase() === "client";
  if (
    isClient &&
    (attributes["http.request.method"] != null ||
      attributes["http.method"] != null ||
      attributes["url.full"] != null)
  ) {
    return "http";
  }

  return "app";
}

export function withOxiscopeSegment(span, segment) {
  if (span && typeof span.setAttribute === "function" && segment) {
    span.setAttribute("oxiscope.segment", String(segment));
  }
  return span;
}

export function annotateGraphqlSpan(span, { operationName, document } = {}) {
  if (!span || typeof span.setAttribute !== "function") return span;
  if (operationName) {
    span.setAttribute("graphql.operation.name", String(operationName));
  }
  if (document) {
    span.setAttribute("graphql.document", String(document));
  }
  return span;
}

/**
 * OpenTelemetry SpanProcessor that attaches clean `in_app` V8 stack traces,
 * canonical `oxiscope.category`, and Next.js route hints on span start.
 */
export class OxiscopeSpanProcessor {
  constructor(options = {}) {
    this.enabled = options.enabled ?? isEnabledByDefault();
    this.appRoot = options.appRoot ?? safeDefaultAppRoot();
    this.maxFrames = options.maxFrames ?? 8;
    this.captureStacktrace = options.captureStacktrace ?? true;
    this.captureCategories = options.captureCategories ?? true;
    this.ignoredPatterns = options.ignoredPatterns ?? DEFAULT_IGNORED_PATTERNS;
  }

  onStart(span, _parentContext) {
    if (!this.enabled || !span || typeof span.setAttribute !== "function") return;
    if (typeof span.isRecording === "function" && !span.isRecording()) return;

    const attrs = span.attributes || {};
    if (attrs["next.route"] && !attrs["http.route"]) {
      span.setAttribute("http.route", String(attrs["next.route"]));
    }

    const category = inferSpanCategory({
      name: span.name,
      kind: span.kind,
      attributes: attrs,
    });
    if (this.captureCategories && !attrs["oxiscope.category"]) {
      span.setAttribute("oxiscope.category", category);
    }

    if (
      this.captureStacktrace &&
      (category === "db" || category === "http" || category === "cache") &&
      !attrs["code.stacktrace"]
    ) {
      const frames = extractInAppStack({
        appRoot: this.appRoot,
        maxFrames: this.maxFrames,
        ignoredPatterns: this.ignoredPatterns,
      });
      if (frames.length > 0) {
        span.setAttribute("code.stacktrace", frames.join("\n"));
        const top = parseStackFrame(frames[0]);
        if (top) {
          if (!attrs["code.filepath"]) span.setAttribute("code.filepath", top.filepath);
          if (top.lineno && !attrs["code.lineno"]) span.setAttribute("code.lineno", top.lineno);
          if (top.functionName && !attrs["code.function"]) {
            span.setAttribute("code.function", top.functionName);
          }
        }
      }
    }
  }

  onEnd(_span) {}

  forceFlush() {
    return Promise.resolve();
  }

  shutdown() {
    return Promise.resolve();
  }
}

const APM_ITEM_TYPES = new Set(["transaction", "profile", "span"]);

function parseSentryDsn(dsnStr) {
  const url = new URL(String(dsnStr));
  const projectId = url.pathname.replace(/^\/+|\/+$/g, "");
  const publicKey = url.username;
  if (!projectId || !publicKey) {
    throw new Error("oxiscopeDsn must be a valid Sentry DSN containing public key and project ID");
  }
  const basePath = `${url.protocol}//${url.host}`;
  return {
    dsn: String(dsnStr),
    publicKey,
    endpoint: `${basePath}/api/${projectId}/envelope/`,
    authHeader: `Sentry sentry_version=7, sentry_key=${publicKey}`,
  };
}

function serializeJsEnvelope(headers, items) {
  const lines = [JSON.stringify(headers || {})];
  for (const [itemHeaders, payload] of items) {
    lines.push(JSON.stringify(itemHeaders || {}));
    if (typeof payload === "string") {
      lines.push(payload);
    } else if (payload instanceof Uint8Array) {
      lines.push(new TextDecoder().decode(payload));
    } else {
      lines.push(JSON.stringify(payload ?? {}));
    }
  }
  return `${lines.join("\n")}\n`;
}

/**
 * Create a Sentry-compatible split transport that routes APM items
 * (`transaction`, `profile`, `span`) to Oxiscope best-effort while keeping error
 * events and other telemetry flowing untouched to the primary Sentry DSN.
 */
export function createSentrySplitTransport(options = {}) {
  const {
    oxiscopeDsn,
    upstreamTransport,
    upstreamTracesSampleRate = 0,
    mirrorErrors = false,
    enabled = isEnabledByDefault(),
    fetchImpl = globalThis.fetch,
  } = options;

  if (!upstreamTransport || typeof upstreamTransport.send !== "function") {
    throw new Error("createSentrySplitTransport requires an upstreamTransport with send(envelope)");
  }

  const parsedDsn = oxiscopeDsn ? parseSentryDsn(oxiscopeDsn) : null;
  const stats = {
    sent: 0,
    failed: 0,
    dropped: 0,
    upstreamForwardedTransactions: 0,
    upstreamDroppedTransactions: 0,
    lastError: null,
  };
  const pendingOxiscope = new Set();

  function trackOxiscopeSend(promise) {
    const p = Promise.resolve(promise).finally(() => pendingOxiscope.delete(p));
    pendingOxiscope.add(p);
  }

  return {
    getStats() {
      return { ...stats };
    },
    async send(envelope) {
      if (!enabled || !parsedDsn || typeof fetchImpl !== "function") {
        return upstreamTransport.send(envelope);
      }

      const [headers = {}, items = []] = Array.isArray(envelope) ? envelope : [{}, []];
      const apmItems = [];
      const otherItems = [];
      for (const item of items) {
        const itemType = item?.[0]?.type || "event";
        if (APM_ITEM_TYPES.has(itemType)) {
          apmItems.push(item);
        } else {
          otherItems.push(item);
        }
      }

      const oxiscopeItems = mirrorErrors
        ? [...apmItems, ...otherItems.filter((item) => (item?.[0]?.type || "event") === "event")]
        : apmItems;

      if (oxiscopeItems.length > 0) {
        const oxiHeaders = { ...headers, dsn: parsedDsn.dsn };
        if (oxiHeaders.trace && typeof oxiHeaders.trace === "object") {
          oxiHeaders.trace = { ...oxiHeaders.trace, public_key: parsedDsn.publicKey };
        }
        const body = serializeJsEnvelope(oxiHeaders, oxiscopeItems);
        const sendPromise = Promise.resolve()
          .then(() =>
            fetchImpl(parsedDsn.endpoint, {
              method: "POST",
              headers: {
                "content-type": "application/x-sentry-envelope",
                "x-sentry-auth": parsedDsn.authHeader,
              },
              body,
            })
          )
          .then((res) => {
            if (res && typeof res.ok === "boolean" && !res.ok) {
              stats.failed += 1;
              stats.dropped += 1;
              stats.lastError = `HTTP ${res.status ?? "error"}`;
              return;
            }
            stats.sent += 1;
          })
          .catch((err) => {
            stats.failed += 1;
            stats.dropped += 1;
            stats.lastError = err instanceof Error ? err.message : String(err);
          });
        trackOxiscopeSend(sendPromise);
      }

      let keepUpstreamApm = false;
      let rewrittenTrace = null;
      const hasTransaction = apmItems.some((item) => item?.[0]?.type === "transaction");
      const rawTargetRate =
        typeof upstreamTracesSampleRate === "function"
          ? Number(upstreamTracesSampleRate(headers))
          : Number(upstreamTracesSampleRate);
      const targetRate = Number.isFinite(rawTargetRate)
        ? Math.min(1, Math.max(0, rawTargetRate))
        : 0;

      if (apmItems.length > 0 && targetRate > 0) {
        const trace = headers.trace && typeof headers.trace === "object" ? headers.trace : null;
        const parsedSdkRate = trace?.sample_rate != null ? Number(trace.sample_rate) : 1;
        const sdkRate = Number.isFinite(parsedSdkRate) && parsedSdkRate > 0 ? parsedSdkRate : 1;
        const effectiveRate = Math.min(targetRate, sdkRate);
        const sampleRand = trace?.sample_rand != null ? Number(trace.sample_rand) : null;
        keepUpstreamApm =
          sampleRand != null && Number.isFinite(sampleRand)
            ? sampleRand < effectiveRate
            : Math.random() < (sdkRate >= 1 ? effectiveRate : effectiveRate / sdkRate);
        if (keepUpstreamApm && trace) {
          rewrittenTrace = { ...trace, sample_rate: String(effectiveRate) };
        }
      }

      if (hasTransaction) {
        if (keepUpstreamApm) {
          stats.upstreamForwardedTransactions += 1;
        } else {
          stats.upstreamDroppedTransactions += 1;
        }
      }

      const primaryItems = keepUpstreamApm ? [...otherItems, ...apmItems] : otherItems;
      if (primaryItems.length === 0) {
        return { statusCode: 200 };
      }
      const primaryHeaders = rewrittenTrace ? { ...headers, trace: rewrittenTrace } : headers;
      return upstreamTransport.send([primaryHeaders, primaryItems]);
    },
    async flush(timeout) {
      await Promise.allSettled([...pendingOxiscope]);
      if (typeof upstreamTransport.flush === "function") {
        return upstreamTransport.flush(timeout);
      }
      return true;
    },
  };
}
