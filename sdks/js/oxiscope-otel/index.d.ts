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
