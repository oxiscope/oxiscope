import { computed, signal, Text, View } from "nsh";
import { Input } from "nsh/base";
import { buildFlameTree, type FlameBar } from "./flamegraph";
import type { EventSequenceNode, RawSpan, TopFunctionItem, TraceDetail } from "./types";
import { ActionBtn, Badge, Card, isInAppFrameLine, opColor, PALETTE } from "./ui";

export function TraceStudio(props: {
  trace: () => TraceDetail | null;
  onClose: () => void;
  onBackToEndpoint?: () => void;
  backLabel?: () => string;
}) {
  const subTab = signal<"sequence" | "flame" | "logs">("sequence");
  const selectedSeqIdx = signal<number>(0);
  const inAppOnly = signal<boolean>(false);
  const flameSearch = signal<string>("");
  const zoomKey = signal<string | null>(null);
  const selectedBar = signal<FlameBar | null>(null);
  const fnSort = signal<"self" | "total">("self");

  const flameTree = computed(() =>
    buildFlameTree(props.trace()?.profile, {
      inAppOnly: inAppOnly(),
      zoomKey: zoomKey(),
      search: flameSearch(),
    }),
  );

  return (
    <If when={props.trace() !== null}>
      {() => {
        const t = () => props.trace()!;
        const seq = () => t().event_sequence ?? [];
        const selectedNode = (): EventSequenceNode | null => seq()[selectedSeqIdx()] ?? seq()[0] ?? null;
        const matchedSpans = (): RawSpan[] => {
          const node = selectedNode();
          const allSpans = t().payload?.spans ?? [];
          if (!node || !node.span_ids.length) return [];
          const wanted = new Set(node.span_ids);
          return allSpans.filter((sp) => sp.span_id && wanted.has(sp.span_id));
        };

        const sortedHotFns = (): TopFunctionItem[] => {
          const list = [...(t().profile?.top_functions ?? [])];
          list.sort((a, b) =>
            fnSort() === "total"
              ? b.total_samples - a.total_samples
              : b.self_samples - a.self_samples,
          );
          return list;
        };

        return (
          <Card gap={14}>
            <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
              <View style={{ flexDirection: "row", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
                <Text style={{ color: PALETTE.text, fontSize: 16, fontWeight: "700" }}>
                  {`Trace: ${t().transaction}`}
                </Text>
                <Badge label={t().platform || "unknown"} tone="accent" />
                <Badge label={`${t().duration_ms} ms`} tone="ok" />
                <If when={t().has_n_plus_one}>
                  <Badge label="N+1 Detected" tone="warn" />
                </If>
                <If when={Boolean(t().profile)}>
                  <Badge label={`Profiled (${t().profile?.sample_count ?? 0} samples)`} tone="ok" />
                </If>
              </View>
              <View style={{ flexDirection: "row", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
                <If when={Boolean(props.onBackToEndpoint)}>
                  <ActionBtn
                    label={props.backLabel?.() ?? "← Back to Endpoint"}
                    small
                    primary
                    onPress={() => props.onBackToEndpoint?.()}
                    testID="back-to-endpoint"
                  />
                </If>
                <ActionBtn label="Close Trace" small onPress={props.onClose} testID="close-trace-detail" />
              </View>
            </View>

            <View style={{ flexDirection: "row", gap: 8, flexWrap: "wrap" }}>
              <ActionBtn
                label={`Event Sequence (${seq().length})`}
                small
                active={subTab() === "sequence"}
                onPress={() => subTab.set("sequence")}
                testID="trace-tab-sequence"
              />
              <ActionBtn
                label={t().profile ? `Stack Flamegraph (${t().profile?.sample_count ?? 0})` : "Stack Flamegraph (None)"}
                small
                active={subTab() === "flame"}
                onPress={() => subTab.set("flame")}
                testID="trace-tab-flame"
              />
              <ActionBtn
                label={`Logs & Errors (${(t().correlated_logs?.length ?? 0) + (t().linked_errors?.length ?? 0)})`}
                small
                active={subTab() === "logs"}
                onPress={() => subTab.set("logs")}
                testID="trace-tab-logs"
              />
            </View>

            <If when={subTab() === "sequence"}>
              <View style={{ gap: 12 }}>
                <If
                  when={seq().length > 0}
                  else={<Text style={{ color: PALETTE.muted, fontSize: 12 }}>No spans captured in this transaction.</Text>}
                >
                  <View style={{ gap: 4 }}>
                    <Each of={seq()} key={(node) => `${node.depth}:${node.op}:${node.start_offset_ms}:${node.description}`}>
                      {(item, idx) => {
                        const n = (): EventSequenceNode => item();
                        const active = () => selectedSeqIdx() === idx();
                        const indent = Math.min(4, n().depth) * 16;
                        const totalDur = Math.max(0.01, t().duration_ms);
                        const barLeft = `${Number(Math.max(0, Math.min(96, (n().start_offset_ms / totalDur) * 100)).toFixed(1))}%` as `${number}%`;
                        const barWidth = `${Number(Math.max(2, Math.min(100, n().pct_of_trace)).toFixed(1))}%` as `${number}%`;
                        return (
                          <View
                            testID={`seq-row-${idx()}`}
                            class="cursor-pointer"
                            hoverStyle={{ borderColor: PALETTE.accent }}
                            onPress={() => selectedSeqIdx.set(idx())}
                            style={{
                              flexDirection: "row",
                              alignItems: "center",
                              gap: 10,
                              paddingVertical: 6,
                              paddingHorizontal: 8,
                              borderRadius: 6,
                              backgroundColor: active() ? "rgba(91,140,255,0.14)" : PALETTE.surface2,
                              borderColor: active() ? PALETTE.accent : "transparent",
                              borderWidth: 1,
                            }}
                          >
                            <View style={{ flex: 2, minWidth: 240, paddingLeft: indent, gap: 2 }}>
                              <View style={{ flexDirection: "row", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
                                <If when={n().count > 1}>
                                  <Badge label={`${n().count}x`} tone={n().is_n_plus_one ? "warn" : "accent"} />
                                </If>
                                <If when={n().is_n_plus_one}>
                                  <Badge label="N+1" tone="warn" />
                                </If>
                                <Text style={{ color: opColor(n().op), fontSize: 11, fontWeight: "700" }}>{n().op}</Text>
                              </View>
                              <Text style={{ color: PALETTE.text, fontSize: 12, numberOfLines: 1 }}>{n().description || "span"}</Text>
                            </View>
                            <View style={{ flex: 1, minWidth: 140, height: 14, borderRadius: 4, backgroundColor: PALETTE.bg, position: "relative", overflow: "hidden" }}>
                              <View
                                style={{
                                  position: "absolute",
                                  top: 2,
                                  left: barLeft,
                                  width: barWidth,
                                  height: 10,
                                  borderRadius: 2,
                                  backgroundColor: opColor(n().op),
                                }}
                              />
                            </View>
                            <View style={{ width: 110, alignItems: "flex-end" }}>
                              <Text style={{ color: PALETTE.text, fontSize: 12, fontWeight: "600" }}>{`${n().duration_ms} ms`}</Text>
                              <Text style={{ color: PALETTE.muted, fontSize: 10 }}>{`self ${n().self_ms}ms · ${n().pct_of_trace}%`}</Text>
                            </View>
                          </View>
                        );
                      }}
                    </Each>
                  </View>
                </If>

                <If when={selectedNode() !== null}>
                  {() => {
                    const node = () => selectedNode()!;
                    return (
                      <View
                        style={{
                          padding: 12,
                          borderRadius: 8,
                          backgroundColor: PALETTE.bg,
                          borderColor: PALETTE.border,
                          borderWidth: 1,
                          gap: 8,
                        }}
                      >
                        <Text style={{ color: PALETTE.accent, fontSize: 12, fontWeight: "700" }}>
                          {`Span Inspector · ${node().op} (${node().count}x, ${node().duration_ms} ms)`}
                        </Text>
                        <Text style={{ color: "#dbeafe", fontSize: 12 }}>{node().description}</Text>
                        <If when={Boolean(node().source_location)}>
                          <Text style={{ color: PALETTE.muted, fontSize: 11 }}>{`Top Callsite: ${node().source_location}`}</Text>
                        </If>
                        <If when={(node().call_stack?.length ?? 0) > 0}>
                          <View style={{ gap: 3, paddingTop: 4 }}>
                            <Text style={{ color: PALETTE.ok, fontSize: 11, fontWeight: "700" }}>Call Stack (Backtrace)</Text>
                            <Each of={node().call_stack} key={(f) => f}>
                              {(frame, fi) => {
                                const inApp = isInAppFrameLine(frame());
                                return (
                                  <Text style={{ color: inApp ? "#f8fafc" : PALETTE.muted, fontSize: 11 }}>
                                    {`#${fi() + 1}  ${frame()}`}
                                  </Text>
                                );
                              }}
                            </Each>
                          </View>
                        </If>
                        <If when={matchedSpans().length > 1}>
                          <View style={{ gap: 3, paddingTop: 6 }}>
                            <Text style={{ color: PALETTE.muted, fontSize: 11, fontWeight: "700" }}>
                              {`Individual Spans in Group (${matchedSpans().length} shown)`}
                            </Text>
                            <Each of={matchedSpans().slice(0, 8)} key={(sp) => sp.span_id ?? sp.description ?? ""}>
                              {(sp) => {
                                const ms =
                                  sp().timestamp && sp().start_timestamp
                                    ? (((sp().timestamp! - sp().start_timestamp!) * 1000).toFixed(2))
                                    : "0.00";
                                return (
                                  <Text style={{ color: PALETTE.muted, fontSize: 11 }}>
                                    {`• ${sp().span_id ?? "span"} (${ms} ms) — ${sp().description ?? ""}`}
                                  </Text>
                                );
                              }}
                            </Each>
                          </View>
                        </If>
                      </View>
                    );
                  }}
                </If>
              </View>
            </If>

            <If when={subTab() === "flame"}>
              <View style={{ gap: 12 }}>
                <If
                  when={Boolean(t().profile) && flameTree().rows.length > 0}
                  else={
                    <Text style={{ color: PALETTE.muted, fontSize: 13 }}>
                      No CPU/wall stack profile attached to this trace. Enable StackProf/Vernier (`config.profiles_sample_rate = 1.0`) to capture method-level flamegraphs.
                    </Text>
                  }
                >
                  <View style={{ gap: 10 }}>
                    <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", flexWrap: "wrap", gap: 8 }}>
                      <View style={{ flexDirection: "row", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
                        <ActionBtn
                          label="All Frames"
                          small
                          active={!inAppOnly()}
                          onPress={() => inAppOnly.set(false)}
                          testID="flame-filter-all"
                        />
                        <ActionBtn
                          label="In-App Only"
                          small
                          active={inAppOnly()}
                          onPress={() => inAppOnly.set(true)}
                          testID="flame-filter-inapp"
                        />
                        <If when={zoomKey() !== null}>
                          <ActionBtn
                            label="Reset Zoom"
                            small
                            primary
                            onPress={() => zoomKey.set(null)}
                            testID="flame-reset-zoom"
                          />
                        </If>
                      </View>
                      <View style={{ width: 220 }}>
                        <Input
                          value={flameSearch()}
                          onChange={({ value }) => flameSearch.set(value)}
                          placeholder="Search method / file..."
                          style={{
                            fontSize: 12,
                            padding: 7,
                            borderWidth: 1,
                            borderColor: PALETTE.border,
                            borderRadius: 6,
                            backgroundColor: PALETTE.surface2,
                            color: PALETTE.text,
                          }}
                        />
                      </View>
                    </View>

                    <View
                      style={{
                        padding: 10,
                        borderRadius: 8,
                        backgroundColor: PALETTE.bg,
                        borderColor: PALETTE.border,
                        borderWidth: 1,
                        gap: 3,
                      }}
                    >
                      <Text style={{ color: PALETTE.muted, fontSize: 11 }}>
                        {`Icicle Flamegraph (Root -> Leaf, ${flameTree().totalSamples} samples, click any bar to inspect & zoom)`}
                      </Text>
                      <Each of={flameTree().rows} key={(r) => r.depth}>
                        {(rowAccessor) => (
                          <View style={{ height: 24, position: "relative", width: "100%" }}>
                            <Each of={rowAccessor().bars} key={(bar) => bar.id}>
                              {(barAcc) => {
                                const b = () => barAcc();
                                const isSel = () => selectedBar()?.id === b().id;
                                return (
                                  <View
                                    testID={`flame-bar-${b().depth}-${b().fnName}`}
                                    class="cursor-pointer"
                                    hoverStyle={{ borderColor: "#ffffff" }}
                                    onPress={() => {
                                      selectedBar.set(b());
                                      zoomKey.set(b().id);
                                    }}
                                    style={{
                                      position: "absolute",
                                      top: 1,
                                      left: `${Number(b().leftPct.toFixed(2))}%` as `${number}%`,
                                      width: `${Number(b().widthPct.toFixed(2))}%` as `${number}%`,
                                      height: 22,
                                      backgroundColor: b().color,
                                      borderColor: isSel() ? "#ffffff" : "#0b0e14",
                                      borderWidth: 1,
                                      borderRadius: 3,
                                      paddingHorizontal: 4,
                                      justifyContent: "center",
                                      overflow: "hidden",
                                    }}
                                  >
                                    <Text style={{ color: "#ffffff", fontSize: 11, fontWeight: b().inApp ? "700" : "400", numberOfLines: 1 }}>
                                      {`${b().label} (${b().pct}%)`}
                                    </Text>
                                  </View>
                                );
                              }}
                            </Each>
                          </View>
                        )}
                      </Each>
                    </View>

                    <If when={selectedBar() !== null}>
                      {() => {
                        const b = () => selectedBar()!;
                        return (
                          <View
                            style={{
                              padding: 10,
                              borderRadius: 7,
                              backgroundColor: PALETTE.surface2,
                              borderColor: PALETTE.accent,
                              borderWidth: 1,
                              flexDirection: "row",
                              justifyContent: "space-between",
                              flexWrap: "wrap",
                              gap: 8,
                            }}
                          >
                            <View style={{ gap: 2 }}>
                              <Text style={{ color: PALETTE.text, fontSize: 13, fontWeight: "700" }}>{b().fnName}</Text>
                              <Text style={{ color: PALETTE.muted, fontSize: 11 }}>
                                {`${b().filename || "<runtime>"}${b().lineno ? `:${b().lineno}` : ""}`}
                              </Text>
                            </View>
                            <Text style={{ color: PALETTE.accent, fontSize: 12, fontWeight: "700" }}>
                              {`Self: ${b().selfMs}ms (${b().selfPct}%) · Total: ${b().ms}ms (${b().pct}%) · ${b().samples} samples`}
                            </Text>
                          </View>
                        );
                      }}
                    </If>

                    <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
                      <Text style={{ color: PALETTE.text, fontSize: 13, fontWeight: "700" }}>Hot Functions Ranking</Text>
                      <View style={{ flexDirection: "row", gap: 6 }}>
                        <ActionBtn label="Sort: Self Time" small active={fnSort() === "self"} onPress={() => fnSort.set("self")} />
                        <ActionBtn label="Sort: Total Time" small active={fnSort() === "total"} onPress={() => fnSort.set("total")} />
                      </View>
                    </View>

                    <View style={{ gap: 4 }}>
                      <Each of={sortedHotFns().slice(0, 12)} key={(f) => `${f.function}:${f.filename ?? ""}:${f.lineno ?? 0}`}>
                        {(fnItem) => {
                          const fn = (): TopFunctionItem => fnItem();
                          return (
                            <View
                              style={{
                                flexDirection: "row",
                                justifyContent: "space-between",
                                alignItems: "center",
                                paddingHorizontal: 10,
                                paddingVertical: 6,
                                borderRadius: 6,
                                backgroundColor: PALETTE.surface2,
                                gap: 8,
                              }}
                            >
                              <View style={{ flex: 1 }}>
                                <View style={{ flexDirection: "row", alignItems: "center", gap: 6 }}>
                                  <Badge label={fn().in_app ? "IN-APP" : "LIB"} tone={fn().in_app ? "ok" : "muted"} />
                                  <Text style={{ color: PALETTE.text, fontSize: 12, fontWeight: "600" }}>{fn().function}</Text>
                                </View>
                                <If when={Boolean(fn().filename)}>
                                  <Text style={{ color: PALETTE.muted, fontSize: 11 }}>{`${fn().filename}${fn().lineno ? `:${fn().lineno}` : ""}`}</Text>
                                </If>
                              </View>
                              <Text style={{ color: PALETTE.text, fontSize: 12 }}>
                                {`self ${fn().self_pct}% (${fn().self_ms ?? 0}ms) · total ${fn().total_pct}%`}
                              </Text>
                            </View>
                          );
                        }}
                      </Each>
                    </View>
                  </View>
                </If>
              </View>
            </If>

            <If when={subTab() === "logs"}>
              <View style={{ gap: 10 }}>
                <If when={(t().linked_errors?.length ?? 0) > 0}>
                  <View style={{ gap: 6 }}>
                    <Text style={{ color: PALETTE.danger, fontSize: 13, fontWeight: "700" }}>Linked Error Events</Text>
                    <Each of={t().linked_errors} key={(e) => e.event_id}>
                      {(errAcc) => (
                        <View style={{ padding: 8, borderRadius: 6, backgroundColor: PALETTE.surface2, borderColor: PALETTE.danger, borderWidth: 1 }}>
                          <Text style={{ color: PALETTE.text, fontSize: 12, fontWeight: "600" }}>{errAcc().title}</Text>
                          <Text style={{ color: PALETTE.muted, fontSize: 11 }}>{`event=${errAcc().event_id} · issue=${errAcc().issue_id}`}</Text>
                        </View>
                      )}
                    </Each>
                  </View>
                </If>

                <Text style={{ color: PALETTE.text, fontSize: 13, fontWeight: "700" }}>Correlated Logs</Text>
                <If
                  when={(t().correlated_logs?.length ?? 0) > 0}
                  else={<Text style={{ color: PALETTE.muted, fontSize: 12 }}>No correlated logs recorded for trace_id.</Text>}
                >
                  <View style={{ gap: 5 }}>
                    <Each of={t().correlated_logs} key={(l) => l.id}>
                      {(logAcc) => {
                        const l = () => logAcc();
                        return (
                          <View style={{ padding: 8, borderRadius: 6, backgroundColor: PALETTE.surface2, gap: 2 }}>
                            <View style={{ flexDirection: "row", gap: 6, alignItems: "center" }}>
                              <Badge label={l().level} tone={l().level === "error" || l().level === "fatal" ? "err" : l().level === "warn" ? "warn" : "accent"} />
                              <Text style={{ color: PALETTE.muted, fontSize: 11 }}>{l().service}</Text>
                            </View>
                            <Text style={{ color: PALETTE.text, fontSize: 12 }}>{l().body}</Text>
                          </View>
                        );
                      }}
                    </Each>
                  </View>
                </If>
              </View>
            </If>
          </Card>
        );
      }}
    </If>
  );
}
