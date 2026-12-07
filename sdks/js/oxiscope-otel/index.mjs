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

function extractJsTransactionPayload(apmItems) {
  const txItem = apmItems.find((item) => item?.[0]?.type === "transaction");
  if (!txItem) return {};
  const payload = txItem[1];
  if (payload && typeof payload === "object" && !(payload instanceof Uint8Array)) {
    return payload;
  }
  const text =
    typeof payload === "string"
      ? payload
      : payload instanceof Uint8Array
        ? new TextDecoder().decode(payload)
        : "";
  if (!text) return {};
  try {
    const parsed = JSON.parse(text);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed : {};
  } catch {
    return {};
  }
}

function normalizeJsSampleRate(raw) {
  if (raw === true) return 1;
  if (raw === false || raw == null) return 0;
  const n = Number(raw);
  return Number.isFinite(n) ? Math.min(1, Math.max(0, n)) : 0;
}

function formatSampleRate(rate) {
  if (rate === 0 || rate >= 0.0001) return String(rate);
  return rate.toFixed(12).replace(/0+$/, "").replace(/\.$/, ".0");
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

      if (apmItems.length > 0) {
        const txPayload =
          typeof upstreamTracesSampleRate === "function" ? extractJsTransactionPayload(apmItems) : {};
        const rawTargetRate =
          typeof upstreamTracesSampleRate === "function"
            ? upstreamTracesSampleRate(headers, txPayload)
            : upstreamTracesSampleRate;
        const targetRate = normalizeJsSampleRate(rawTargetRate);

        if (targetRate > 0) {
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
            rewrittenTrace = { ...trace, sample_rate: formatSampleRate(effectiveRate) };
          }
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

const MAX_WEB_WRITE_BYTES = 16_384;

const WEB_READ_EXACT_PATHS = new Set([
  "/api/v1/capabilities",
  "/api/v1/queue",
  "/api/v1/diagnose",
  "/api/v1/projects",
  "/api/v1/issues",
  "/api/v1/logs",
  "/api/v1/logs/patterns",
  "/api/v1/logs/stats",
  "/api/v1/apm/endpoints",
  "/api/v1/apm/endpoints/detail",
  "/api/v1/apm/endpoints/trace-node",
  "/api/v1/apm/n-plus-one",
  "/api/v1/apm/trends",
  "/api/v1/deploys",
  "/api/v1/releases",
  "/api/v1/monitors",
]);

const WEB_READ_PARAM_PATTERNS = [
  /^\/api\/v1\/issues\/([^/]+)$/,
  /^\/api\/v1\/issues\/([^/]+)\/context$/,
  /^\/api\/v1\/events\/([^/]+)$/,
  /^\/api\/v1\/apm\/traces\/([^/]+)$/,
];

const WEB_WRITE_PARAM_PATTERNS = [
  /^\/api\/v1\/issues\/([^/]+)$/,
  /^\/api\/v1\/issues\/([^/]+)\/status$/,
];

function normalizeMountPrefix(raw) {
  const s = String(raw ?? "").trim().replace(/\/+$/, "");
  if (!s) return "";
  return s.startsWith("/") ? s : `/${s}`;
}

function escapeHtml(s) {
  return String(s ?? "").replace(
    /[&<>"']/g,
    (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]),
  );
}

function jsonErrorResponse(status, code, message) {
  return new Response(
    JSON.stringify({ error: message, code, retryable: status === 503 }),
    {
      status,
      headers: {
        "content-type": "application/json",
        "cache-control": "no-store",
        "x-content-type-options": "nosniff",
      },
    },
  );
}

function webErrorResponse(status, message, asHtml) {
  if (!asHtml) {
    return jsonErrorResponse(
      status,
      status === 503 ? "upstream_unavailable" : "forbidden",
      message,
    );
  }
  const html = `<!doctype html>
<html lang="en">
<head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Oxiscope Unavailable</title>
<style>body{margin:0;background:#0b0e14;color:#edf2f7;font-family:-apple-system,BlinkMacSystemFont,sans-serif;display:flex;align-items:center;justify-content:center;min-height:100vh}.card{max-width:520px;background:#121722;border:1px solid #252f42;border-radius:10px;padding:22px}h2{margin:0 0 8px}p{margin:0;color:#8b9bb4;line-height:1.5}</style>
</head>
<body><div class="card"><h2>Oxiscope Dashboard Unavailable (${status})</h2><p>${escapeHtml(message)}</p></div></body>
</html>`;
  return new Response(html, {
    status,
    headers: {
      "content-type": "text/html; charset=utf-8",
      "cache-control": "no-store",
      "x-content-type-options": "nosniff",
    },
  });
}

function validateUiAssetPath(rel) {
  if (!rel || rel.includes("\\") || rel.includes("\0")) return null;
  let decoded;
  try {
    decoded = decodeURIComponent(rel);
  } catch {
    return null;
  }
  if (!decoded || decoded.includes("\\") || decoded.includes("\0") || decoded.startsWith("/")) {
    return null;
  }
  const parts = decoded.split("/");
  if (parts.some((seg) => seg === "" || seg === "." || seg === "..")) {
    return null;
  }
  return rel;
}

function safeParamSegment(seg) {
  if (!seg || seg.includes("\\") || seg.includes("\0")) return false;
  let decoded;
  try {
    decoded = decodeURIComponent(seg);
  } catch {
    return false;
  }
  if (
    !decoded ||
    decoded === "." ||
    decoded === ".." ||
    decoded.includes("/") ||
    decoded.includes("\\") ||
    decoded.includes("\0")
  ) {
    return false;
  }
  return true;
}

function isAllowedReadApi(method, path) {
  if (method !== "GET" && method !== "HEAD") return false;
  if (WEB_READ_EXACT_PATHS.has(path)) return true;
  return WEB_READ_PARAM_PATTERNS.some((re) => {
    const m = re.exec(path);
    return m && safeParamSegment(m[1]);
  });
}

function isWriteApi(method, path) {
  if (method === "PATCH") {
    const m = WEB_WRITE_PARAM_PATTERNS[0].exec(path);
    return Boolean(m && safeParamSegment(m[1]));
  }
  if (method === "POST") {
    const m = WEB_WRITE_PARAM_PATTERNS[1].exec(path);
    return Boolean(m && safeParamSegment(m[1]));
  }
  return false;
}

function resolveOxiscopeUrl(explicitUrl) {
  const envUrl = typeof process !== "undefined" ? process?.env?.OXISCOPE_URL : "";
  const envDsn = typeof process !== "undefined" ? process?.env?.OXISCOPE_DSN : "";
  let raw = String(explicitUrl ?? envUrl ?? "").trim().replace(/\/+$/, "");
  if (!raw && envDsn) {
    try {
      const u = new URL(String(envDsn).trim());
      if (u.protocol === "http:" || u.protocol === "https:") {
        raw = u.origin;
      }
    } catch {
      raw = "";
    }
  }
  if (!raw) return null;
  try {
    const parsed = new URL(raw);
    if ((parsed.protocol !== "http:" && parsed.protocol !== "https:") || !parsed.host) {
      return null;
    }
    return parsed.toString().replace(/\/+$/, "");
  } catch {
    return null;
  }
}

function resolveApiToken(explicitToken) {
  const envTok = typeof process !== "undefined" ? process?.env?.OXISCOPE_API_TOKEN : "";
  const tok = String(explicitToken ?? envTok ?? "").trim();
  return tok || null;
}

function isProductionEnv() {
  return typeof process !== "undefined" && process?.env?.NODE_ENV === "production";
}

function sameOriginJsonRequest(request, reqUrl) {
  const ct = String(request.headers.get("content-type") ?? "").toLowerCase();
  if (!ct.startsWith("application/json")) return false;

  const secFetchSite = String(request.headers.get("sec-fetch-site") ?? "")
    .trim()
    .toLowerCase();
  if (secFetchSite && secFetchSite !== "same-origin" && secFetchSite !== "none") {
    return false;
  }

  const origin = String(request.headers.get("origin") ?? "").trim();
  if (origin) {
    let originHost;
    try {
      originHost = new URL(origin).host.toLowerCase();
    } catch {
      return false;
    }
    const xfHost = String(request.headers.get("x-forwarded-host") ?? "")
      .split(",")[0]
      .trim()
      .toLowerCase();
    const hostHdr = String(request.headers.get("host") ?? "").trim().toLowerCase();
    const expectedHost = xfHost || hostHdr || reqUrl.host.toLowerCase();
    if (!expectedHost || originHost !== expectedHost) {
      return false;
    }
  }
  return true;
}

function rewriteDashboardHtml(html, basePath, allowWrites) {
  let out = String(html);
  if (basePath) {
    const prefix = `${basePath}/ui/`;
    out = out.replaceAll('"/ui/', `"${prefix}`).replaceAll("'/ui/", `'${prefix}`);
  }
  out = out.replace(/<script[^>]*id=["']nsh-params["'][^>]*>[\s\S]*?<\/script>/gi, "");
  const safeJson = JSON.stringify({
    apiBase: basePath,
    proxyAuth: true,
    allowWrites: Boolean(allowWrites),
  })
    .replace(/</g, "\\u003c")
    .replace(/>/g, "\\u003e")
    .replace(/&/g, "\\u0026");
  const tag = `<script type="application/json" id="nsh-params">${safeJson}</script>`;
  if (/<\/head>/i.test(out)) {
    return out.replace(/<\/head>/i, `${tag}</head>`);
  }
  return `${tag}${out}`;
}

function redactProjectKeys(text) {
  try {
    const parsed = JSON.parse(text);
    if (parsed && Array.isArray(parsed.items)) {
      for (const item of parsed.items) {
        if (item && typeof item === "object") {
          delete item.ingest_key;
        }
      }
      return JSON.stringify(parsed);
    }
  } catch {
    // Fall through with original response text if non-JSON.
  }
  return text;
}

/**
 * Create a Web Fetch handler (`(request: Request) => Promise<Response>`) that
 * serves the Oxiscope UI under a host-authenticated route (e.g. Next.js App
 * Router `/admin/oxiscope/[[...path]]/route.ts`), attaching `OXISCOPE_API_TOKEN`
 * server-side and enforcing a read-only allow-list by default.
 * @param {import("./index").OxiscopeWebOptions} [options]
 */
export function createOxiscopeFetchHandler(options = {}) {
  const fetchFn = options.fetchImpl ?? globalThis.fetch;
  const timeoutMs = Number.isFinite(options.timeoutMs) && options.timeoutMs > 0 ? options.timeoutMs : 5000;
  const fixedBasePath = normalizeMountPrefix(options.basePath ?? "");
  const allowWrites =
    options.allowWrites ??
    (typeof process !== "undefined" &&
      String(process?.env?.OXISCOPE_WEB_ALLOW_WRITES ?? "").trim().toLowerCase() === "true");
  const allowUnmounted =
    Boolean(options.allowUnmountedInProduction) ||
    (typeof process !== "undefined" &&
      String(process?.env?.OXISCOPE_WEB_ALLOW_UNMOUNTED ?? "").trim().toLowerCase() === "true");

  async function upstreamFetch(targetPath, init, { bearer = false, asHtml = false } = {}) {
    const baseUrl = resolveOxiscopeUrl(options.url);
    const token = resolveApiToken(options.apiToken);
    if (!baseUrl) {
      return {
        error: webErrorResponse(
          503,
          "Oxiscope URL is not configured (set OXISCOPE_URL or options.url).",
          asHtml,
        ),
      };
    }
    if (bearer && !token) {
      return {
        error: webErrorResponse(
          503,
          "Oxiscope API token is not configured (set OXISCOPE_API_TOKEN or options.apiToken).",
          false,
        ),
      };
    }
    if (typeof fetchFn !== "function") {
      return { error: webErrorResponse(503, "fetch is unavailable in this runtime.", asHtml) };
    }

    const headers = new Headers(init?.headers ?? {});
    headers.set("accept-encoding", "identity");
    if (bearer && token) {
      headers.set("authorization", `Bearer ${token}`);
    }
    const signal =
      init?.signal ??
      (typeof AbortSignal !== "undefined" && typeof AbortSignal.timeout === "function"
        ? AbortSignal.timeout(timeoutMs)
        : undefined);

    try {
      const resp = await fetchFn(`${baseUrl}${targetPath}`, {
        ...init,
        headers,
        signal,
      });
      return { resp };
    } catch {
      return { error: webErrorResponse(503, "Oxiscope server unreachable.", asHtml) };
    }
  }

  return async function oxiscopeFetchHandler(request) {
    const reqUrl = new URL(request.url);
    const basePath = fixedBasePath;

    if (isProductionEnv() && !basePath && !allowUnmounted) {
      return webErrorResponse(
        403,
        "Oxiscope dashboard refuses to run unmounted at '/' in production. Set basePath (e.g. '/oxiscope') behind host authentication or allowUnmountedInProduction: true.",
        reqUrl.pathname === "/" || String(request.headers.get("accept") ?? "").includes("text/html"),
      );
    }

    if (typeof options.authorize === "function") {
      const ok = await options.authorize(request);
      if (!ok) {
        return jsonErrorResponse(403, "forbidden", "Forbidden");
      }
    }

    let subpath = reqUrl.pathname || "/";
    if (basePath) {
      if (subpath === basePath) {
        subpath = "/";
      } else if (subpath.startsWith(`${basePath}/`)) {
        subpath = subpath.slice(basePath.length) || "/";
      } else {
        return jsonErrorResponse(404, "not_found", "not found");
      }
    }

    const method = String(request.method || "GET").toUpperCase();

    if (subpath === "/") {
      if (method !== "GET" && method !== "HEAD") {
        return jsonErrorResponse(405, "method_not_allowed", "method not allowed");
      }
      const { resp, error } = await upstreamFetch("/ui/", { method: "GET" }, { asHtml: true });
      if (error) return error;
      if (resp.status !== 200) {
        return webErrorResponse(
          resp.status === 401 ? 503 : 502,
          `Unexpected response from Oxiscope UI (${resp.status}).`,
          true,
        );
      }
      const html = rewriteDashboardHtml(await resp.text(), basePath, allowWrites);
      return new Response(method === "HEAD" ? null : html, {
        status: 200,
        headers: {
          "content-type": "text/html; charset=utf-8",
          "cache-control": "no-store",
          "x-content-type-options": "nosniff",
          "x-frame-options": "SAMEORIGIN",
          "referrer-policy": "no-referrer",
        },
      });
    }

    if (subpath.startsWith("/ui/")) {
      if (method !== "GET" && method !== "HEAD") {
        return jsonErrorResponse(405, "method_not_allowed", "method not allowed");
      }
      const rel = validateUiAssetPath(subpath.slice("/ui/".length));
      if (!rel) {
        return jsonErrorResponse(400, "invalid_request", "invalid ui asset path");
      }
      const extraHeaders = {};
      const inm = request.headers.get("if-none-match");
      if (inm) extraHeaders["if-none-match"] = inm;
      const { resp, error } = await upstreamFetch(`/ui/${rel}`, {
        method: "GET",
        headers: extraHeaders,
      });
      if (error) return error;
      const outHeaders = {
        "x-content-type-options": "nosniff",
        "cache-control": resp.headers.get("cache-control") || "public, max-age=300",
      };
      const ct = resp.headers.get("content-type");
      if (ct) outHeaders["content-type"] = ct;
      const etag = resp.headers.get("etag");
      if (etag) outHeaders.etag = etag;
      const buf = method === "HEAD" ? null : await resp.arrayBuffer();
      return new Response(buf, { status: resp.status, headers: outHeaders });
    }

    if (isWriteApi(method, subpath)) {
      if (!allowWrites) {
        return jsonErrorResponse(
          403,
          "forbidden",
          "Issue status updates are disabled (enable allowWrites: true or OXISCOPE_WEB_ALLOW_WRITES=true).",
        );
      }
      if (!sameOriginJsonRequest(request, reqUrl)) {
        return jsonErrorResponse(403, "forbidden", "Cross-origin or non-JSON mutation rejected.");
      }
      const rawBytes = new Uint8Array(await request.arrayBuffer());
      if (rawBytes.byteLength > MAX_WEB_WRITE_BYTES) {
        return jsonErrorResponse(413, "payload_too_large", "request body too large");
      }
      const { resp, error } = await upstreamFetch(
        `${subpath}${reqUrl.search}`,
        {
          method,
          headers: { "content-type": "application/json" },
          body: rawBytes,
        },
        { bearer: true },
      );
      if (error) return error;
      return new Response(await resp.text(), {
        status: resp.status,
        headers: {
          "content-type": resp.headers.get("content-type") || "application/json",
          "cache-control": "no-store",
          "x-content-type-options": "nosniff",
        },
      });
    }

    if (isAllowedReadApi(method, subpath)) {
      const { resp, error } = await upstreamFetch(
        `${subpath}${reqUrl.search}`,
        { method: "GET" },
        { bearer: true },
      );
      if (error) return error;
      let text = method === "HEAD" ? "" : await resp.text();
      if (resp.status === 200 && method !== "HEAD" && subpath === "/api/v1/projects") {
        text = redactProjectKeys(text);
      }
      return new Response(method === "HEAD" ? null : text, {
        status: resp.status,
        headers: {
          "content-type": resp.headers.get("content-type") || "application/json",
          "cache-control": "no-store",
          "x-content-type-options": "nosniff",
        },
      });
    }

    return jsonErrorResponse(404, "not_found", "not found");
  };
}

/**
 * Create a Node HTTP / Express / Fastify middleware handler `(req, res) => Promise<void>`
 * mounting the Oxiscope dashboard behind host authentication.
 * @param {import("./index").OxiscopeWebOptions} [options]
 */
export function createOxiscopeWebHandler(options = {}) {
  const fixedBase = normalizeMountPrefix(options.basePath ?? "");

  return async function oxiscopeNodeWebHandler(req, res) {
    const expressBase = normalizeMountPrefix(req?.baseUrl ?? "");
    const effectiveBase = expressBase || fixedBase;
    const handler =
      effectiveBase === fixedBase
        ? createOxiscopeFetchHandler(options)
        : createOxiscopeFetchHandler({ ...options, basePath: effectiveBase });

    const proto = String(req?.headers?.["x-forwarded-proto"] ?? "")
      .split(",")[0]
      .trim() || (req?.socket?.encrypted ? "https" : "http");
    const host = String(req?.headers?.["x-forwarded-host"] ?? req?.headers?.host ?? "127.0.0.1")
      .split(",")[0]
      .trim();
    const rawUrl = String(req?.url ?? "/");
    const pathAndQuery =
      expressBase && rawUrl !== expressBase && !rawUrl.startsWith(`${expressBase}/`)
        ? `${expressBase}${rawUrl.startsWith("/") ? rawUrl : `/${rawUrl}`}`
        : rawUrl;
    const fullUrl = `${proto}://${host}${pathAndQuery.startsWith("/") ? pathAndQuery : `/${pathAndQuery}`}`;

    const headers = new Headers();
    for (const [k, v] of Object.entries(req?.headers ?? {})) {
      if (Array.isArray(v)) {
        for (const item of v) headers.append(k, String(item));
      } else if (v !== undefined) {
        headers.set(k, String(v));
      }
    }

    const method = String(req?.method ?? "GET").toUpperCase();
    let body;
    if (method !== "GET" && method !== "HEAD" && method !== "OPTIONS") {
      if (req?.body !== undefined && req?.body !== null) {
        const serialized =
          typeof req.body === "string" || req.body instanceof Uint8Array
            ? req.body
            : JSON.stringify(req.body);
        if (Buffer.byteLength(serialized) > MAX_WEB_WRITE_BYTES) {
          const tooLarge = jsonErrorResponse(413, "payload_too_large", "request body too large");
          res.statusCode = tooLarge.status;
          tooLarge.headers.forEach((v, k) => res.setHeader(k, v));
          res.end(await tooLarge.text());
          return;
        }
        body = serialized;
      } else if (typeof req?.[Symbol.asyncIterator] === "function") {
        const chunks = [];
        let total = 0;
        for await (const chunk of req) {
          const buf = typeof chunk === "string" ? Buffer.from(chunk) : chunk;
          total += buf.length;
          if (total > MAX_WEB_WRITE_BYTES) {
            const tooLarge = jsonErrorResponse(413, "payload_too_large", "request body too large");
            res.statusCode = tooLarge.status;
            tooLarge.headers.forEach((v, k) => res.setHeader(k, v));
            res.end(await tooLarge.text());
            return;
          }
          chunks.push(buf);
        }
        body = chunks.length ? Buffer.concat(chunks) : undefined;
      }
    }

    const webReq = new Request(fullUrl, { method, headers, body });
    const webRes = await handler(webReq);
    res.statusCode = webRes.status;
    webRes.headers.forEach((value, key) => {
      res.setHeader(key, value);
    });
    if (method === "HEAD") {
      res.end();
    } else {
      const outBuf = Buffer.from(await webRes.arrayBuffer());
      res.end(outBuf);
    }
  };
}
