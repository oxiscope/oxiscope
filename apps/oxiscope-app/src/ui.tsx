import { Text, View } from "nsh";
import type { JSX } from "nsh";
import { Button } from "nsh/base";
import type { BreakdownMs } from "./types";

export const PALETTE = {
  bg: "#0b0e14",
  surface: "#121722",
  surface2: "#192030",
  border: "#252f42",
  text: "#edf2f7",
  muted: "#8b9bb4",
  accent: "#5b8cff",
  danger: "#ff5c77",
  warn: "#ffb020",
  ok: "#2ecc71",
  db: "#5b8cff",
  view: "#a66bff",
  cache: "#2ec4b6",
  http: "#ff9f43",
  app: "#64748b",
};

type BadgeTone = "accent" | "warn" | "err" | "ok" | "muted" | undefined;

function badgeBg(tone: BadgeTone): string {
  switch (tone) {
    case "warn":
      return "rgba(255,176,32,0.16)";
    case "err":
      return "rgba(255,92,119,0.16)";
    case "ok":
      return "rgba(46,204,113,0.16)";
    case "muted":
      return "rgba(139,155,180,0.14)";
    default:
      return "rgba(91,140,255,0.16)";
  }
}

function badgeFg(tone: BadgeTone): string {
  switch (tone) {
    case "warn":
      return PALETTE.warn;
    case "err":
      return PALETTE.danger;
    case "ok":
      return PALETTE.ok;
    case "muted":
      return PALETTE.muted;
    default:
      return PALETTE.accent;
  }
}

export function Badge(props: { label: string; tone?: "accent" | "warn" | "err" | "ok" | "muted" }) {
  return (
    <View
      style={{
        backgroundColor: badgeBg(props.tone),
        borderColor: badgeFg(props.tone),
        borderWidth: 1,
        borderRadius: 999,
        paddingHorizontal: 8,
        paddingVertical: 2,
        alignSelf: "flex-start",
      }}
    >
      <Text style={{ color: badgeFg(props.tone), fontSize: 11, fontWeight: "600" }}>{props.label}</Text>
    </View>
  );
}

export function ActionBtn(props: {
  label: string;
  onPress: () => void;
  primary?: boolean;
  active?: boolean;
  small?: boolean;
  testID?: string;
}) {
  return (
    <Button
      testID={props.testID}
      selected={Boolean(props.active)}
      onPress={props.onPress}
      class="cursor-pointer"
      hoverStyle={{ borderColor: PALETTE.accent }}
      style={{
        backgroundColor: props.primary
          ? PALETTE.accent
          : props.active
            ? "rgba(91,140,255,0.22)"
            : PALETTE.surface2,
        borderColor: props.primary || props.active ? PALETTE.accent : PALETTE.border,
        borderWidth: 1,
        borderRadius: 6,
        paddingHorizontal: props.small ? 9 : 12,
        paddingVertical: props.small ? 5 : 7,
        alignSelf: "flex-start",
      }}
    >
      <Text
        style={{
          color: props.primary ? "#ffffff" : props.active ? "#dbe7ff" : PALETTE.text,
          fontSize: props.small ? 12 : 13,
          fontWeight: "600",
        }}
      >
        {props.label}
      </Text>
    </Button>
  );
}

export function Card(props: { children: JSX.Element; gap?: number }) {
  return (
    <View
      style={{
        backgroundColor: PALETTE.surface,
        borderColor: PALETTE.border,
        borderWidth: 1,
        borderRadius: 10,
        padding: 16,
        gap: props.gap ?? 12,
      }}
    >
      {props.children}
    </View>
  );
}

export function KpiCard(props: { label: string; value: string; sub?: string }) {
  return (
    <View
      style={{
        flex: 1,
        minWidth: 160,
        backgroundColor: PALETTE.surface2,
        borderColor: PALETTE.border,
        borderWidth: 1,
        borderRadius: 8,
        padding: 12,
        gap: 4,
      }}
    >
      <Text style={{ color: PALETTE.muted, fontSize: 12 }}>{props.label}</Text>
      <Text style={{ color: PALETTE.text, fontSize: 19, fontWeight: "700" }}>{props.value}</Text>
      <If when={Boolean(props.sub)}>
        <Text style={{ color: PALETTE.muted, fontSize: 11 }}>{props.sub ?? ""}</Text>
      </If>
    </View>
  );
}

function segWidth(b: BreakdownMs, key: keyof BreakdownMs, width: number): number {
  const tot = Math.max(0.01, (b.db || 0) + (b.view || 0) + (b.cache || 0) + (b.http || 0) + (b.app || 0));
  return Math.max(0, Math.round(((b[key] || 0) / tot) * width));
}

export function BreakdownBar(props: { b: BreakdownMs; width?: number; height?: number }) {
  return (
    <View
      style={{
        flexDirection: "row",
        width: props.width ?? 140,
        height: props.height ?? 10,
        borderRadius: 4,
        overflow: "hidden",
        backgroundColor: PALETTE.surface2,
      }}
    >
      <If when={segWidth(props.b, "db", props.width ?? 140) > 0}>
        <View style={{ width: segWidth(props.b, "db", props.width ?? 140), height: props.height ?? 10, backgroundColor: PALETTE.db }} />
      </If>
      <If when={segWidth(props.b, "view", props.width ?? 140) > 0}>
        <View style={{ width: segWidth(props.b, "view", props.width ?? 140), height: props.height ?? 10, backgroundColor: PALETTE.view }} />
      </If>
      <If when={segWidth(props.b, "cache", props.width ?? 140) > 0}>
        <View style={{ width: segWidth(props.b, "cache", props.width ?? 140), height: props.height ?? 10, backgroundColor: PALETTE.cache }} />
      </If>
      <If when={segWidth(props.b, "http", props.width ?? 140) > 0}>
        <View style={{ width: segWidth(props.b, "http", props.width ?? 140), height: props.height ?? 10, backgroundColor: PALETTE.http }} />
      </If>
      <If when={segWidth(props.b, "app", props.width ?? 140) > 0}>
        <View style={{ width: segWidth(props.b, "app", props.width ?? 140), height: props.height ?? 10, backgroundColor: PALETTE.app }} />
      </If>
    </View>
  );
}

export function BreakdownLegend() {
  const items: Array<[string, string]> = [
    ["SQL / DB", PALETTE.db],
    ["View / UI", PALETTE.view],
    ["Cache", PALETTE.cache],
    ["HTTP Client", PALETTE.http],
    ["App / Self", PALETTE.app],
  ];
  return (
    <View style={{ flexDirection: "row", flexWrap: "wrap", gap: 14 }}>
      <Each of={items} key={(item) => item[0]}>
        {(item) => (
          <View style={{ flexDirection: "row", alignItems: "center", gap: 6 }}>
            <View style={{ width: 10, height: 10, borderRadius: 2, backgroundColor: item()[1] }} />
            <Text style={{ color: PALETTE.muted, fontSize: 12 }}>{item()[0]}</Text>
          </View>
        )}
      </Each>
    </View>
  );
}

export function opColor(op: string | undefined): string {
  if (!op) return PALETTE.app;
  if (op.startsWith("db") || op.startsWith("redis") || op === "instantiation.active_record") {
    return PALETTE.db;
  }
  if (op.startsWith("cache")) return PALETTE.cache;
  if (op.startsWith("http.client") || op.startsWith("fetch")) return PALETTE.http;
  if (
    op.startsWith("template") ||
    op.startsWith("view") ||
    op.startsWith("ui.") ||
    op.startsWith("rsc.") ||
    op.startsWith("nextjs.")
  ) {
    return PALETTE.view;
  }
  return PALETTE.app;
}

export function isInAppFrameLine(frame: string): boolean {
  const low = frame.toLowerCase();
  if (low.includes("vendor/bundle") || low.includes("/gems/") || low.includes("node_modules")) {
    return false;
  }
  return (
    low.includes("app/") ||
    low.includes("app.rb") ||
    low.includes("src/") ||
    low.includes("lib/") ||
    !low.startsWith("/")
  );
}
