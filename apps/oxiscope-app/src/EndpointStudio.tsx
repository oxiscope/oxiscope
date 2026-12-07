import { signal, Text, View } from "nsh";
import type {
  AggregateTraceNode,
  EndpointDetail,
  EndpointItem,
  HistogramBucket,
  SqlQueryItem,
  TopFunctionItem,
  TraceNodeDetail,
  TraceSummary,
} from "./types";
import { ActionBtn, Badge, BreakdownBar, BreakdownLegend, Card, isInAppFrameLine, KpiCard, opColor, PALETTE } from "./ui";

export function EndpointsTable(props: {
  items: () => EndpointItem[];
  projectLabel: () => string;
  windowLabel: () => string;
  onWidenWindow?: () => void;
  onSelectEndpoint: (txName: string) => void;
}) {
  return (
    <Card>
      <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
        <Text style={{ color: PALETTE.text, fontSize: 14, fontWeight: "700" }}>
          {`Endpoints · ${props.projectLabel()} · Window ${props.windowLabel()} (${props.items().length})`}
        </Text>
        <BreakdownLegend />
      </View>
      <If
        when={props.items().length > 0}
        else={
          <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", flexWrap: "wrap", gap: 8 }}>
            <Text style={{ color: PALETTE.muted, fontSize: 13 }}>
              {`No APM transactions recorded for ${props.projectLabel()} in the last ${props.windowLabel()}.`}
            </Text>
            <If when={Boolean(props.onWidenWindow)}>
              <ActionBtn label="Expand to 30d" small onPress={() => props.onWidenWindow?.()} testID="expand-window-btn" />
            </If>
          </View>
        }
      >
        <View style={{ gap: 6 }}>
          <Each of={props.items()} key={(r) => `${r.transaction}|${r.op}`}>
            {(row, idx) => {
              const r = () => row();
              return (
                <View
                  testID={`endpoint-row-${idx()}`}
                  class="cursor-pointer"
                  hoverStyle={{ borderColor: PALETTE.accent }}
                  onPress={() => props.onSelectEndpoint(r().transaction)}
                  style={{
                    flexDirection: "row",
                    flexWrap: "wrap",
                    alignItems: "center",
                    justifyContent: "space-between",
                    gap: 10,
                    padding: 12,
                    borderRadius: 8,
                    backgroundColor: PALETTE.surface2,
                    borderColor: PALETTE.border,
                    borderWidth: 1,
                  }}
                >
                  <View style={{ flex: 2, minWidth: 220, gap: 4 }}>
                    <Text style={{ color: PALETTE.text, fontSize: 14, fontWeight: "700" }}>{r().transaction}</Text>
                    <View style={{ flexDirection: "row", alignItems: "center", gap: 6 }}>
                      <Badge label={r().platform || "unknown"} tone="accent" />
                      <Text style={{ color: PALETTE.muted, fontSize: 11 }}>
                        {`${r().op} · ${r().total_time_pct}% total time`}
                      </Text>
                    </View>
                  </View>
                  <View style={{ flexDirection: "row", alignItems: "center", flexWrap: "wrap", gap: 14 }}>
                    <View style={{ width: 64 }}>
                      <Text style={{ color: PALETTE.muted, fontSize: 10 }}>RPM / Cnt</Text>
                      <Text style={{ color: PALETTE.text, fontSize: 12, fontWeight: "600" }}>{`${r().rpm} / ${r().count}`}</Text>
                    </View>
                    <View style={{ width: 92 }}>
                      <Text style={{ color: PALETTE.muted, fontSize: 10 }}>p50 / p95</Text>
                      <Text style={{ color: PALETTE.text, fontSize: 12, fontWeight: "600" }}>{`${r().p50_ms} / ${r().p95_ms} ms`}</Text>
                    </View>
                    <View style={{ width: 84 }}>
                      <Text style={{ color: PALETTE.muted, fontSize: 10 }}>Apdex / Misery</Text>
                      <Text style={{ color: PALETTE.text, fontSize: 12 }}>{`${(r().apdex ?? 1).toFixed(2)} / ${((r().user_misery ?? 0) * 100).toFixed(0)}%`}</Text>
                    </View>
                    <View style={{ gap: 3 }}>
                      <BreakdownBar b={r().breakdown_ms} width={116} height={9} />
                      <Text style={{ color: PALETTE.muted, fontSize: 10 }}>{`DB ${r().breakdown_ms.db}ms · App ${r().breakdown_ms.app}ms`}</Text>
                    </View>
                    <View style={{ flexDirection: "row", gap: 6, minWidth: 90, justifyContent: "flex-end" }}>
                      <If when={r().n_plus_one_count > 0}>
                        <Badge label={`N+1 ${r().n_plus_one_count}`} tone="warn" />
                      </If>
                      <If when={r().error_count > 0}>
                        <Badge label={`Err ${r().error_count}`} tone="err" />
                      </If>
                      <Text style={{ color: PALETTE.accent, fontSize: 13, fontWeight: "700" }}>{String(r().impact_score)}</Text>
                    </View>
                  </View>
                </View>
              );
            }}
          </Each>
        </View>
      </If>
    </Card>
  );
}

function HistogramBars(props: { buckets: () => HistogramBucket[] }) {
  const shown = () => props.buckets().slice(0, 20);
  const maxC = () => Math.max(1, ...shown().map((b) => b.count));
  return (
    <View style={{ gap: 6 }}>
      <If
        when={shown().length > 0}
        else={<Text style={{ color: PALETTE.muted, fontSize: 12 }}>No histogram buckets available.</Text>}
      >
        <View style={{ flexDirection: "row", alignItems: "flex-end", height: 96, gap: 4, paddingTop: 8 }}>
          <Each of={shown()} key={(b) => b.bucket}>
            {(bucket) => {
              const b = () => bucket();
              return (
                <View style={{ flex: 1, alignItems: "center", gap: 3 }}>
                  <View style={{ width: "100%", height: Math.max(6, Math.round((b().count / maxC()) * 76)), backgroundColor: PALETTE.accent, borderRadius: 3 }} />
                  <Text style={{ color: PALETTE.muted, fontSize: 9 }}>{`${Math.round(b().min_ms)}`}</Text>
                </View>
              );
            }}
          </Each>
        </View>
      </If>
    </View>
  );
}

export function EndpointDetailStudio(props: {
  detail: () => EndpointDetail | null;
  latencyRange: () => "full" | "fastest" | "slowest";
  expandedNodeId: () => number | null;
  selectedTraceNode: () => TraceNodeDetail | null;
  onChangeAggregateSlice: (range: "full" | "fastest" | "slowest", nodeId: number | null) => void;
  onInspectTraceNode: (nodeId: number) => void;
  onClose: () => void;
  onSelectTrace: (eventId: string) => void;
}) {
  const expandedSqlFp = signal<string | null>(null);

  return (
    <If when={props.detail() !== null}>
      {() => {
        const d = () => props.detail()!;
        return (
          <Card gap={16}>
            <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
              <View style={{ flexDirection: "row", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
                <Text style={{ color: PALETTE.text, fontSize: 17, fontWeight: "700" }}>{d().transaction}</Text>
                <Badge label={d().platform || "unknown"} tone="accent" />
                <If when={(d().profile_count ?? 0) > 0}>
                  <Badge label={`${d().profile_count} profiles`} tone="ok" />
                </If>
              </View>
              <ActionBtn label="Close Detail" small onPress={props.onClose} testID="close-endpoint-detail" />
            </View>

            <View style={{ flexDirection: "row", flexWrap: "wrap", gap: 10 }}>
              <KpiCard label="Requests / Apdex" value={`${d().count} / ${(d().apdex ?? 1).toFixed(2)}`} sub={`${d().rpm} rpm`} />
              <KpiCard label="p50 / p95 / p99" value={`${d().p50_ms} / ${d().p95_ms} / ${d().p99_ms} ms`} sub={`Mean ${d().mean_ms} ms`} />
              <KpiCard
                label="Skylight Breakdown (DB / View / App)"
                value={`${d().breakdown_ms.db} / ${d().breakdown_ms.view} / ${d().breakdown_ms.app} ms`}
                sub={`Cache ${d().breakdown_ms.cache}ms · HTTP ${d().breakdown_ms.http}ms`}
              />
              <KpiCard
                label="User Misery / Avg Allocs"
                value={`${((d().user_misery ?? 0) * 100).toFixed(1)}%`}
                sub={`${d().avg_allocations} ruby allocs`}
              />
            </View>

            <View style={{ flexDirection: "row", flexWrap: "wrap", gap: 16 }}>
              <View style={{ flex: 1, minWidth: 280, gap: 8 }}>
                <Text style={{ color: PALETTE.text, fontSize: 14, fontWeight: "700" }}>Latency Distribution (ms)</Text>
                <View style={{ backgroundColor: PALETTE.surface2, borderColor: PALETTE.border, borderWidth: 1, borderRadius: 8, padding: 12 }}>
                  <HistogramBars buckets={() => d().histogram} />
                </View>
              </View>

              <View style={{ flex: 1, minWidth: 320, gap: 8 }}>
                <Text style={{ color: PALETTE.text, fontSize: 14, fontWeight: "700" }}>Recent Exemplar Traces (Click to Open Sequence &amp; Flamegraph)</Text>
                <View style={{ gap: 6 }}>
                  <Each of={d().traces} key={(t) => t.event_id}>
                    {(tr, idx) => {
                      const t = (): TraceSummary => tr();
                      return (
                        <View
                          testID={`exemplar-trace-${idx()}`}
                          class="cursor-pointer"
                          hoverStyle={{ borderColor: PALETTE.accent }}
                          onPress={() => props.onSelectTrace(t().event_id)}
                          style={{
                            flexDirection: "row",
                            alignItems: "center",
                            justifyContent: "space-between",
                            gap: 8,
                            padding: 9,
                            borderRadius: 7,
                            backgroundColor: PALETTE.surface2,
                            borderColor: PALETTE.border,
                            borderWidth: 1,
                          }}
                        >
                          <View style={{ flexDirection: "row", alignItems: "center", gap: 6 }}>
                            <Badge
                              label={t().sample_reason}
                              tone={t().sample_reason === "error" ? "err" : t().sample_reason === "n_plus_one" ? "warn" : "accent"}
                            />
                            <If when={Boolean(t().has_profile)}>
                              <Badge label="PROFILED" tone="ok" />
                            </If>
                            <Text style={{ color: PALETTE.text, fontSize: 12, fontWeight: "600" }}>{`${t().duration_ms} ms`}</Text>
                          </View>
                          <Text style={{ color: PALETTE.muted, fontSize: 11 }}>{`${t().span_count} spans · ${t().status}`}</Text>
                        </View>
                      );
                    }}
                  </Each>
                </View>
              </View>
            </View>

            <If when={Boolean(d().aggregate_trace)}>
              {() => {
                const agg = () => d().aggregate_trace!;
                return (
                  <View style={{ gap: 10 }}>
                    <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
                      <View style={{ gap: 2 }}>
                        <Text style={{ color: PALETTE.text, fontSize: 14, fontWeight: "700" }}>
                          Aggregate Trace (Cross-Request Hot Path)
                        </Text>
                        <Text style={{ color: PALETTE.muted, fontSize: 11 }}>
                          {`${agg().trace_count} sampled traces · est. ${agg().population_estimated_count} requests`}
                        </Text>
                      </View>
                      <View style={{ flexDirection: "row", gap: 6, flexWrap: "wrap" }}>
                        <ActionBtn
                          label="Full"
                          small
                          active={props.latencyRange() === "full"}
                          onPress={() => props.onChangeAggregateSlice("full", null)}
                          testID="agg-slice-full"
                        />
                        <ActionBtn
                          label="Fastest 10%"
                          small
                          active={props.latencyRange() === "fastest"}
                          onPress={() => props.onChangeAggregateSlice("fastest", null)}
                          testID="agg-slice-fastest"
                        />
                        <ActionBtn
                          label="Slowest 10%"
                          small
                          active={props.latencyRange() === "slowest"}
                          onPress={() => props.onChangeAggregateSlice("slowest", null)}
                          testID="agg-slice-slowest"
                        />
                        <If when={props.expandedNodeId() !== null}>
                          <ActionBtn
                            label="Reset Subtree"
                            small
                            primary
                            onPress={() => props.onChangeAggregateSlice(props.latencyRange(), null)}
                            testID="agg-reset-subtree"
                          />
                        </If>
                      </View>
                    </View>

                    <If
                      when={(agg().nodes?.length ?? 0) > 0}
                      else={<Text style={{ color: PALETTE.muted, fontSize: 12 }}>{agg().tree_text || "No sampled traces available in this window."}</Text>}
                    >
                      <View style={{ gap: 4 }}>
                        <Each of={agg().nodes} key={(n) => `${n.node_id}:${n.depth}`}>
                          {(nodeAcc) => {
                            const n = (): AggregateTraceNode => nodeAcc();
                            const indent = Math.min(4, n().depth) * 14;
                            const pctBar = `${Number(Math.max(2, Math.min(100, n().pct_of_trace)).toFixed(1))}%` as `${number}%`;
                            const isSel = () => props.selectedTraceNode()?.node_id === n().node_id;
                            return (
                              <View
                                testID={`agg-node-${n().node_id}`}
                                class="cursor-pointer"
                                hoverStyle={{ borderColor: PALETTE.accent }}
                                onPress={() => props.onInspectTraceNode(n().node_id)}
                                style={{
                                  flexDirection: "row",
                                  alignItems: "center",
                                  justifyContent: "space-between",
                                  gap: 10,
                                  paddingVertical: 6,
                                  paddingHorizontal: 8,
                                  borderRadius: 6,
                                  backgroundColor: isSel() ? "rgba(91,140,255,0.14)" : PALETTE.surface2,
                                  borderColor: isSel() ? PALETTE.accent : PALETTE.border,
                                  borderWidth: 1,
                                }}
                              >
                                <View style={{ flex: 2, minWidth: 220, paddingLeft: indent, gap: 2 }}>
                                  <View style={{ flexDirection: "row", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
                                    <Badge label={`#${n().node_id} ${n().category}`} tone={n().is_n_plus_one ? "warn" : "accent"} />
                                    <If when={n().avg_reps > 1.05}>
                                      <Badge label={`×${n().avg_reps}`} tone={n().is_n_plus_one ? "warn" : "muted"} />
                                    </If>
                                    <If when={n().is_n_plus_one}>
                                      <Badge label="N+1" tone="warn" />
                                    </If>
                                  </View>
                                  <Text style={{ color: PALETTE.text, fontSize: 12, numberOfLines: 1 }}>{n().label}</Text>
                                </View>
                                <View style={{ flex: 1, minWidth: 110, height: 10, borderRadius: 4, backgroundColor: PALETTE.bg, overflow: "hidden" }}>
                                  <View style={{ width: pctBar, height: 10, backgroundColor: opColor(n().op) }} />
                                </View>
                                <View style={{ flexDirection: "row", alignItems: "center", gap: 8 }}>
                                  <View style={{ alignItems: "flex-end", minWidth: 120 }}>
                                    <Text style={{ color: PALETTE.text, fontSize: 12, fontWeight: "600" }}>{`${n().avg_duration_ms} ms (${n().pct_of_trace}%)`}</Text>
                                    <Text style={{ color: PALETTE.muted, fontSize: 10 }}>{`self ${n().avg_self_ms}ms · ${n().occurrence_pct}% occ`}</Text>
                                  </View>
                                  <If when={n().has_children}>
                                    <ActionBtn
                                      label="Subtree"
                                      small
                                      onPress={() => props.onChangeAggregateSlice(props.latencyRange(), n().node_id)}
                                      testID={`agg-subtree-${n().node_id}`}
                                    />
                                  </If>
                                </View>
                              </View>
                            );
                          }}
                        </Each>
                      </View>
                    </If>

                    <If when={props.selectedTraceNode() !== null}>
                      {() => {
                        const nd = () => props.selectedTraceNode()!;
                        return (
                          <View
                            testID="agg-node-inspector"
                            style={{
                              padding: 12,
                              borderRadius: 8,
                              backgroundColor: PALETTE.bg,
                              borderColor: PALETTE.accent,
                              borderWidth: 1,
                              gap: 6,
                            }}
                          >
                            <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
                              <Text style={{ color: PALETTE.accent, fontSize: 12, fontWeight: "700" }}>
                                {`Node #${nd().node_id} · ${nd().op} (${nd().occurrence_count}/${nd().trace_count} traces · ${nd().occurrence_pct}%)`}
                              </Text>
                              <Text style={{ color: PALETTE.muted, fontSize: 11 }}>
                                {`when present ${nd().avg_when_present_ms}ms · max ${nd().max_reps}x · ${nd().avg_allocations} allocs`}
                              </Text>
                            </View>
                            <Text style={{ color: "#dbeafe", fontSize: 12 }}>{nd().description || nd().label}</Text>
                            <If when={(nd().call_stack?.length ?? 0) > 0}>
                              <View style={{ gap: 2, paddingTop: 4 }}>
                                <Text style={{ color: PALETTE.ok, fontSize: 11, fontWeight: "700" }}>Call Stack</Text>
                                <Each of={nd().call_stack} key={(frame) => frame}>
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
                          </View>
                        );
                      }}
                    </If>
                  </View>
                );
              }}
            </If>

            <If when={(d().top_functions?.length ?? 0) > 0}>
              <View style={{ gap: 8 }}>
                <Text style={{ color: PALETTE.text, fontSize: 14, fontWeight: "700" }}>
                  Method Hotspots (Aggregated StackProf / Profile Self Time)
                </Text>
                <View style={{ gap: 5 }}>
                  <Each of={d().top_functions ?? []} key={(f) => `${f.function}:${f.filename ?? ""}:${f.lineno ?? 0}`}>
                    {(fnItem) => {
                      const fn = (): TopFunctionItem => fnItem();
                      return (
                        <View
                          style={{
                            flexDirection: "row",
                            alignItems: "center",
                            justifyContent: "space-between",
                            gap: 8,
                            paddingHorizontal: 10,
                            paddingVertical: 7,
                            borderRadius: 6,
                            backgroundColor: PALETTE.surface2,
                            borderColor: PALETTE.border,
                            borderWidth: 1,
                          }}
                        >
                          <View style={{ flex: 1, gap: 2 }}>
                            <View style={{ flexDirection: "row", alignItems: "center", gap: 6 }}>
                              <Badge label={fn().in_app ? "IN-APP" : "LIB"} tone={fn().in_app ? "ok" : "muted"} />
                              <Text style={{ color: PALETTE.text, fontSize: 12, fontWeight: "600" }}>{fn().function}</Text>
                            </View>
                            <If when={Boolean(fn().filename)}>
                              <Text style={{ color: PALETTE.muted, fontSize: 11 }}>
                                {`${fn().filename ?? ""}${fn().lineno ? `:${fn().lineno}` : ""}`}
                              </Text>
                            </If>
                          </View>
                          <Text style={{ color: PALETTE.accent, fontSize: 12, fontWeight: "700" }}>
                            {`${fn().self_pct}% self (${fn().avg_self_ms ?? 0}ms) · ${fn().total_pct}% total`}
                          </Text>
                        </View>
                      );
                    }}
                  </Each>
                </View>
              </View>
            </If>

            <View style={{ gap: 8 }}>
              <Text style={{ color: PALETTE.text, fontSize: 14, fontWeight: "700" }}>
                Aggregated SQL Queries &amp; Call Stacks (Click Query to Inspect Stack Frames)
              </Text>
              <If
                when={d().sql_queries.length > 0}
                else={<Text style={{ color: PALETTE.muted, fontSize: 12 }}>No SQL spans recorded.</Text>}
              >
                <View style={{ gap: 8 }}>
                  <Each of={d().sql_queries} key={(s) => s.sql_fingerprint}>
                    {(sqlItem, idx) => {
                      const s = (): SqlQueryItem => sqlItem();
                      const isOpen = () => expandedSqlFp() === s().sql_fingerprint;
                      return (
                        <View
                          testID={`sql-row-${idx()}`}
                          class="cursor-pointer"
                          hoverStyle={{ borderColor: PALETTE.accent }}
                          onPress={() =>
                            expandedSqlFp.set(isOpen() ? null : s().sql_fingerprint)
                          }
                          style={{
                            padding: 10,
                            borderRadius: 8,
                            backgroundColor: PALETTE.surface2,
                            borderColor: isOpen() ? PALETTE.accent : PALETTE.border,
                            borderWidth: 1,
                            gap: 6,
                          }}
                        >
                          <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", flexWrap: "wrap", gap: 8 }}>
                            <View style={{ flexDirection: "row", alignItems: "center", gap: 6 }}>
                              <Badge label={`${s().avg_calls_per_tx}x / req`} tone={s().is_n_plus_one ? "warn" : "accent"} />
                              <If when={s().is_n_plus_one}>
                                <Badge label="N+1" tone="warn" />
                              </If>
                              <If when={(s().call_stack?.length ?? 0) > 1}>
                                <Badge label={`${s().call_stack.length} stack frames`} tone="ok" />
                              </If>
                            </View>
                            <Text style={{ color: PALETTE.text, fontSize: 12, fontWeight: "600" }}>
                              {`Total ${s().total_ms} ms · Avg ${s().avg_ms} ms`}
                            </Text>
                          </View>
                          <Text style={{ color: "#dbeafe", fontSize: 12 }}>{s().sample_sql}</Text>
                          <If when={Boolean(s().source_location)}>
                            <Text style={{ color: PALETTE.muted, fontSize: 11 }}>{`Source: ${s().source_location}`}</Text>
                          </If>
                          <If when={isOpen() && (s().call_stack?.length ?? 0) > 0}>
                            <View
                              style={{
                                marginTop: 4,
                                padding: 10,
                                borderRadius: 6,
                                backgroundColor: PALETTE.bg,
                                borderColor: PALETTE.border,
                                borderWidth: 1,
                                gap: 4,
                              }}
                            >
                              <Text style={{ color: PALETTE.accent, fontSize: 11, fontWeight: "700" }}>SQL Call Stack (Innermost Callsite -&gt; Entry)</Text>
                              <Each of={s().call_stack} key={(frame) => frame}>
                                {(frame, fi) => {
                                  const inApp = isInAppFrameLine(frame());
                                  return (
                                    <Text style={{ color: inApp ? "#f8fafc" : PALETTE.muted, fontSize: 11, fontWeight: inApp ? "600" : "400" }}>
                                      {`#${fi() + 1}  ${frame()}`}
                                    </Text>
                                  );
                                }}
                              </Each>
                            </View>
                          </If>
                        </View>
                      );
                    }}
                  </Each>
                </View>
              </If>
            </View>
          </Card>
        );
      }}
    </If>
  );
}
