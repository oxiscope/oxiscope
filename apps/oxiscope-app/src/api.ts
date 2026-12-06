import { platform, UrlScheme } from "nsh";

export const STORAGE_URL_KEY = "oxiscope_server_url";
export const STORAGE_TOKEN_KEY = "oxiscope_api_token";

export function inferDefaultServerUrl(): string {
  if (platform.os === "web") {
    const raw = UrlScheme.url();
    if (raw) {
      try {
        const u = new URL(raw);
        if (u.protocol === "http:" || u.protocol === "https:") {
          return u.origin;
        }
      } catch {
        // Fallback below if malformed.
      }
    }
  }
  return "http://127.0.0.1:8080";
}

export function normalizeBaseUrl(raw: string): string {
  return raw.trim().replace(/\/+$/, "");
}

export interface ParsedConnectUrl {
  token?: string;
  url?: string;
  cleanedWebUrl?: string;
}

export function parseConnectUrl(rawUrl: string | null): ParsedConnectUrl {
  if (!rawUrl) return {};
  try {
    const u = new URL(rawUrl);
    let token: string | undefined;
    let targetUrl: string | undefined;
    let changedHash = false;
    let changedQuery = false;

    if (u.hash && u.hash.length > 1) {
      const hp = new URLSearchParams(u.hash.slice(1));
      const t = hp.get("token");
      const s = hp.get("url");
      if (t) {
        token = t.trim();
        hp.delete("token");
        changedHash = true;
      }
      if (s) {
        targetUrl = normalizeBaseUrl(s);
        hp.delete("url");
        changedHash = true;
      }
      if (changedHash) {
        const rest = hp.toString();
        u.hash = rest ? `#${rest}` : "";
      }
    }

    const qt = u.searchParams.get("token");
    const qurl = u.searchParams.get("url");
    if (qt) {
      token = qt.trim();
      u.searchParams.delete("token");
      changedQuery = true;
    }
    if (qurl) {
      targetUrl = normalizeBaseUrl(qurl);
      u.searchParams.delete("url");
      changedQuery = true;
    }

    return {
      token,
      url: targetUrl,
      cleanedWebUrl: changedHash || changedQuery ? u.toString() : undefined,
    };
  } catch {
    return {};
  }
}

export class ApiUnauthorizedError extends Error {
  constructor() {
    super("Unauthorized (check API bearer token)");
  }
}

export async function apiRequest<T>(
  baseUrl: string,
  token: string,
  path: string,
  opts: { method?: string; body?: unknown } = {},
): Promise<T> {
  const base = normalizeBaseUrl(baseUrl);
  if (!base) throw new Error("Server URL is required");
  const headers: Record<string, string> = {
    Authorization: `Bearer ${token}`,
  };
  let bodyStr: string | undefined;
  if (opts.body !== undefined) {
    headers["Content-Type"] = "application/json";
    bodyStr = JSON.stringify(opts.body);
  }
  const resp = await fetch(`${base}${path}`, {
    method: opts.method ?? "GET",
    headers,
    body: bodyStr,
  });
  if (resp.status === 401) {
    throw new ApiUnauthorizedError();
  }
  if (!resp.ok) {
    const text = await resp.text().catch(() => "");
    throw new Error(text || `HTTP ${resp.status}`);
  }
  return (await resp.json()) as T;
}
