export interface StackCaptureOptions {
  appRoot?: string;
  maxFrames?: number;
  ignoredPatterns?: string[];
  stackOverride?: string;
}

export interface ParsedStackFrame {
  filepath: string;
  lineno: number;
  functionName?: string;
}

export interface OxiscopeProcessorOptions {
  enabled?: boolean;
  appRoot?: string;
  maxFrames?: number;
  captureStacktrace?: boolean;
  captureCategories?: boolean;
  ignoredPatterns?: string[];
}

export function parseStackFrame(frame: string): ParsedStackFrame | null;
export function extractInAppStack(options?: StackCaptureOptions): string[];
export function inferSpanCategory(input?: {
  name?: string;
  kind?: number | string;
  attributes?: Record<string, unknown>;
}): string;
export function withOxiscopeSegment<T>(span: T, segment: string): T;
export function annotateGraphqlSpan<T>(
  span: T,
  meta?: { operationName?: string; document?: string }
): T;

export class OxiscopeSpanProcessor {
  constructor(options?: OxiscopeProcessorOptions);
  onStart(span: unknown, parentContext?: unknown): void;
  onEnd(span: unknown): void;
  forceFlush(): Promise<void>;
  shutdown(): Promise<void>;
}

export interface SentrySplitTransportStats {
  sent: number;
  failed: number;
  dropped: number;
  upstreamForwardedTransactions: number;
  upstreamDroppedTransactions: number;
  lastError: string | null;
}

export interface SentrySplitTransportOptions {
  oxiscopeDsn?: string;
  upstreamTransport: {
    send(envelope: unknown): Promise<unknown>;
    flush?(timeout?: number): Promise<boolean>;
  };
  upstreamTracesSampleRate?:
    | number
    | ((
        headers: Record<string, unknown>,
        transaction: Record<string, unknown>
      ) => number | boolean);
  mirrorErrors?: boolean;
  enabled?: boolean;
  fetchImpl?: typeof globalThis.fetch;
}

export function createSentrySplitTransport(options: SentrySplitTransportOptions): {
  getStats(): SentrySplitTransportStats;
  send(envelope: unknown): Promise<unknown>;
  flush(timeout?: number): Promise<boolean>;
};

export interface OxiscopeWebOptions {
  url?: string;
  apiToken?: string;
  basePath?: string;
  allowWrites?: boolean;
  timeoutMs?: number;
  allowUnmountedInProduction?: boolean;
  authorize?: (request: Request) => boolean | Promise<boolean>;
  fetchImpl?: typeof globalThis.fetch;
}

export function createOxiscopeFetchHandler(
  options?: OxiscopeWebOptions
): (request: Request) => Promise<Response>;

export function createOxiscopeWebHandler(
  options?: OxiscopeWebOptions
): (req: unknown, res: unknown) => Promise<void>;
