import type { ProfileFrame, ProfilePayload } from "./types";

export interface FlameBar {
  id: string;
  depth: number;
  leftPct: number;
  widthPct: number;
  label: string;
  fnName: string;
  filename: string;
  lineno: number | null;
  inApp: boolean;
  samples: number;
  selfSamples: number;
  ms: number;
  selfMs: number;
  pct: number;
  selfPct: number;
  matched: boolean;
  color: string;
}

export interface FlameRow {
  depth: number;
  bars: FlameBar[];
}

export interface FlameTree {
  rows: FlameRow[];
  maxDepth: number;
  totalSamples: number;
  visibleSamples: number;
  avgSampleMs: number;
  framesById: Record<string, FlameBar>;
}

interface BuildNode {
  key: string;
  fnName: string;
  filename: string;
  lineno: number | null;
  inApp: boolean;
  totalSamples: number;
  selfSamples: number;
  children: Map<string, BuildNode>;
}

function displayFnName(f: ProfileFrame): string {
  if (
    f.module &&
    !f.function.includes("#") &&
    !f.function.includes(".") &&
    !f.function.includes("::")
  ) {
    return `${f.module}#${f.function}`;
  }
  return f.function || "<anonymous>";
}

function frameColor(inApp: boolean, fnName: string, matched: boolean): string {
  if (matched) return "#f59e0b";
  if (!inApp) return "#2f3748";
  let h = 0;
  for (let i = 0; i < fnName.length; i++) {
    h = (h * 31 + fnName.charCodeAt(i)) | 0;
  }
  const palette = ["#3b82f6", "#6366f1", "#14b8a6", "#0ea5e9", "#8b5cf6", "#10b981"];
  return palette[Math.abs(h) % palette.length];
}

export function buildFlameTree(
  profile: ProfilePayload | null | undefined,
  opts: { inAppOnly: boolean; zoomKey: string | null; search: string },
): FlameTree {
  if (!profile || !profile.samples?.length || !profile.stacks?.length || !profile.frames?.length) {
    return { rows: [], maxDepth: 0, totalSamples: 0, visibleSamples: 0, avgSampleMs: 0, framesById: {} };
  }

  const totalSamples = profile.samples.length;
  const avgSampleMs = (profile.duration_ms || 1) / Math.max(1, totalSamples);
  const root: BuildNode = {
    key: "root",
    fnName: profile.transaction || "Request Root",
    filename: "",
    lineno: null,
    inApp: true,
    totalSamples: 0,
    selfSamples: 0,
    children: new Map(),
  };

  for (const s of profile.samples) {
    const rawStack = profile.stacks[s.stack_id];
    if (!rawStack || !rawStack.length) continue;
    // Sentry Sample Format v1 orders stacks leaf-to-root; reverse to build root-down icicle tree.
    let topDown = [...rawStack].reverse();
    if (opts.inAppOnly) {
      topDown = topDown.filter((idx) => profile.frames[idx]?.in_app);
      if (!topDown.length) continue;
    }

    root.totalSamples += 1;
    let cur = root;
    for (let i = 0; i < topDown.length; i++) {
      const f = profile.frames[topDown[i]];
      if (!f) continue;
      const fnName = displayFnName(f);
      const fname = f.filename || "";
      const key = `${fnName}@${fname}`;
      let child = cur.children.get(key);
      if (!child) {
        child = {
          key: `${cur.key}>${key}`,
          fnName,
          filename: fname,
          lineno: f.lineno ?? null,
          inApp: Boolean(f.in_app),
          totalSamples: 0,
          selfSamples: 0,
          children: new Map(),
        };
        cur.children.set(key, child);
      }
      child.totalSamples += 1;
      if (i === topDown.length - 1) {
        child.selfSamples += 1;
      }
      cur = child;
    }
  }

  function findNode(node: BuildNode, targetKey: string): BuildNode | null {
    if (node.key === targetKey) return node;
    for (const c of node.children.values()) {
      const hit = findNode(c, targetKey);
      if (hit) return hit;
    }
    return null;
  }

  const anchor = (opts.zoomKey ? findNode(root, opts.zoomKey) : null) ?? root;
  const anchorSamples = Math.max(1, anchor.totalSamples);
  const query = opts.search.trim().toLowerCase();
  const rows: FlameRow[] = [];
  const framesById: Record<string, FlameBar> = {};
  let maxDepth = 0;

  function emit(node: BuildNode, depth: number, leftPct: number, spanPct: number) {
    if (depth > 18) return;
    while (rows.length <= depth) rows.push({ depth: rows.length, bars: [] });
    maxDepth = Math.max(maxDepth, depth);
    const matched =
      query.length > 0 &&
      (node.fnName.toLowerCase().includes(query) || node.filename.toLowerCase().includes(query));
    const bar: FlameBar = {
      id: node.key,
      depth,
      leftPct,
      widthPct: Math.max(0.6, spanPct),
      label: node.fnName,
      fnName: node.fnName,
      filename: node.filename,
      lineno: node.lineno,
      inApp: node.inApp,
      samples: node.totalSamples,
      selfSamples: node.selfSamples,
      ms: Math.round(node.totalSamples * avgSampleMs * 100) / 100,
      selfMs: Math.round(node.selfSamples * avgSampleMs * 100) / 100,
      pct: Math.round((node.totalSamples / totalSamples) * 1000) / 10,
      selfPct: Math.round((node.selfSamples / totalSamples) * 1000) / 10,
      matched,
      color: frameColor(node.inApp, node.fnName, matched),
    };
    rows[depth].bars.push(bar);
    framesById[bar.id] = bar;

    const kids = [...node.children.values()].sort((a, b) => b.totalSamples - a.totalSamples);
    let cursor = leftPct;
    for (const kid of kids) {
      const kidPct = (kid.totalSamples / anchorSamples) * 100;
      if (kidPct >= 0.4) {
        emit(kid, depth + 1, cursor, kidPct);
      }
      cursor += kidPct;
    }
  }

  emit(anchor, 0, 0, 100);
  return {
    rows,
    maxDepth,
    totalSamples,
    visibleSamples: root.totalSamples,
    avgSampleMs,
    framesById,
  };
}
