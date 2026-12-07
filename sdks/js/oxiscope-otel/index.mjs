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
