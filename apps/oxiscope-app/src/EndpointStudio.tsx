import { computed, Scroll, signal, Text, View } from "nsh";
import type { JSX, ScrollRef } from "nsh";
import { Input } from "nsh/base";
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

export type DetailSectionTab = "overview" | "aggregate" | "sql" | "hotspots" | "all";
export type EndpointSortKey = "impact" | "p95" | "rpm" | "errors";

export function fmtMs(n: number | undefined | null): string {
  const val = Number(n ?? 0);
  if (!Number.isFinite(val)) return "0";
  if (val >= 10) return String(Math.round(val));
  return String(Number(val.toFixed(1)));
}

export function EndpointsTable(props: {
  items: () => EndpointItem[];
  projectLabel: () => string;
  windowLabel: () => string;
  selectedTx?: () => string | null;
  compact?: () => boolean;
  denseTable?: () => boolean;
  filterQuery?: () => string;
  onFilterChange?: (q: string) => void;
  onWidenWindow?: () => void;
  onSelectEndpoint: (txName: string) => void;
  renderInlineDetail?: (txName: string) => JSX.Element;
}) {
  const isCompact = () => Boolean(props.compact?.());
  const isDense = () => !isCompact() && Boolean(props.denseTable?.());
  const localFilter = signal("");
  const query = () => (props.filterQuery ? props.filterQuery() : localFilter());
  const setQuery = (v: string) => {
    if (props.onFilterChange) props.onFilterChange(v);
    else localFilter.set(v);
  };

  const filteredItems = computed(() => {
    const q = query().trim().toLowerCase();
    const list = props.items();
    if (!q) return list;
    return list.filter(
      (r) =>
        r.transaction.toLowerCase().includes(q) ||
        (r.op ?? "").toLowerCase().includes(q) ||
        (r.platform ?? "").toLowerCase().includes(q),
    );
  });

  return (
    <Card gap={isDense() || isCompact() ? 8 : 10}>
      <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
        <Text style={{ color: PALETTE.text, fontSize: isCompact() ? 13 : 14, fontWeight: "700" }}>
          {`Endpoints · ${props.projectLabel()} · ${props.windowLabel()} (${filteredItems().length}/${props.items().length})`}
        </Text>
        <If when={!isCompact()}>
          <BreakdownLegend />
        </If>
      </View>

      <If when={props.items().length > 0}>
        <View style={{ flexDirection: "row", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
          <View style={{ flex: 1, minWidth: 160 }}>
            <Input
              testID="endpoint-filter-input"
              value={query()}
              onChange={({ value }) => setQuery(value)}
              placeholder="Filter endpoints (controller, route, job)..."
              style={{
                fontSize: 12,
                paddingHorizontal: 9,
                paddingVertical: 5,
                borderWidth: 1,
                borderColor: PALETTE.border,
                borderRadius: 6,
                backgroundColor: PALETTE.surface2,
                color: PALETTE.text,
              }}
            />
          </View>
          <If when={Boolean(query().trim())}>
            <ActionBtn label="Clear" small onPress={() => setQuery("")} testID="endpoint-filter-clear" />
          </If>
        </View>
      </If>

      <If
        when={filteredItems().length > 0}
        else={
          <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", flexWrap: "wrap", gap: 8 }}>
            <Text style={{ color: PALETTE.muted, fontSize: 13 }}>
              {props.items().length > 0
                ? `No endpoints match "${query().trim()}".`
                : `No APM transactions recorded for ${props.projectLabel()} in the last ${props.windowLabel()}.`}
            </Text>
            <If when={props.items().length === 0 && Boolean(props.onWidenWindow)}>
              <ActionBtn label="Expand to 30d" small onPress={() => props.onWidenWindow?.()} testID="expand-window-btn" />
            </If>
          </View>
        }
      >
        <View style={{ gap: isDense() ? 3 : 6 }}>
          <If when={isDense()}>
            <View
              style={{
                flexDirection: "row",
                alignItems: "center",
                paddingHorizontal: 10,
                paddingVertical: 4,
                gap: 10,
                borderBottomColor: PALETTE.border,
                borderBottomWidth: 1,
              }}
            >
              <Text style={{ flex: 2, minWidth: 220, color: PALETTE.muted, fontSize: 10, fontWeight: "700" }}>ENDPOINT</Text>
              <Text style={{ width: 66, color: PALETTE.muted, fontSize: 10, fontWeight: "700" }}>RPM / CNT</Text>
              <Text style={{ width: 88, color: PALETTE.muted, fontSize: 10, fontWeight: "700" }}>P50 / P95</Text>
              <Text style={{ width: 82, color: PALETTE.muted, fontSize: 10, fontWeight: "700" }}>APDEX / MIS</Text>
              <Text style={{ width: 106, color: PALETTE.muted, fontSize: 10, fontWeight: "700" }}>BREAKDOWN</Text>
              <Text style={{ width: 130, textAlign: "right", color: PALETTE.muted, fontSize: 10, fontWeight: "700" }}>SIGNALS / IMPACT</Text>
            </View>
          </If>

          <Each of={filteredItems()} key={(r) => `${r.transaction}|${r.op}`}>
            {(row, idx) => {
              const r = () => row();
              const isSelected = () => props.selectedTx?.() === r().transaction;
              return (
                <View style={{ gap: 6 }}>
                  <View
                    testID={`endpoint-row-${idx()}`}
                    class="cursor-pointer"
                    hoverStyle={{ borderColor: PALETTE.accent }}
                    onPress={() => props.onSelectEndpoint(r().transaction)}
                    style={{
                      flexDirection: isCompact() ? "column" : "row",
                      flexWrap: isCompact() || isDense() ? "nowrap" : "wrap",
                      alignItems: isCompact() ? "stretch" : "center",
                      justifyContent: "space-between",
                      gap: isCompact() ? 5 : 10,
                      paddingHorizontal: isDense() || isCompact() ? 10 : 12,
                      paddingVertical: isDense() ? 6 : isCompact() ? 8 : 11,
                      borderRadius: isDense() ? 6 : 8,
                      backgroundColor: isSelected() ? "rgba(91,140,255,0.16)" : PALETTE.surface2,
                      borderColor: isSelected() ? PALETTE.accent : PALETTE.border,
                      borderWidth: isSelected() ? 1.5 : 1,
                      overflow: "hidden",
                    }}
                  >
                    <If
                      when={isCompact()}
                      else={
                        <If
                          when={isDense()}
                          else={
                            <>
                              <View style={{ flex: 2, minWidth: 220, gap: 3 }}>
                                <Text style={{ color: isSelected() ? "#ffffff" : PALETTE.text, fontSize: 14, fontWeight: "700", numberOfLines: 1 }}>
                                  {r().transaction}
                                </Text>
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
                                  <Text style={{ color: PALETTE.text, fontSize: 12, fontWeight: "600" }}>{`${fmtMs(r().p50_ms)} / ${fmtMs(r().p95_ms)} ms`}</Text>
                                </View>
                                <View style={{ width: 84 }}>
                                  <Text style={{ color: PALETTE.muted, fontSize: 10 }}>Apdex / Misery</Text>
                                  <Text style={{ color: PALETTE.text, fontSize: 12 }}>{`${(r().apdex ?? 1).toFixed(2)} / ${((r().user_misery ?? 0) * 100).toFixed(0)}%`}</Text>
                                </View>
                                <View style={{ gap: 3 }}>
                                  <BreakdownBar b={r().breakdown_ms} width={116} height={9} />
                                  <Text style={{ color: PALETTE.muted, fontSize: 10 }}>{`DB ${fmtMs(r().breakdown_ms.db)}ms · App ${fmtMs(r().breakdown_ms.app)}ms`}</Text>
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
                            </>
                          }
                        >
                          {/* Dense single-line table row (Top/Bottom Split & Drill-Down List) */}
                          <>
                            <View style={{ flex: 2, minWidth: 220, flexDirection: "row", alignItems: "center", gap: 7, overflow: "hidden" }}>
                              <Badge label={r().op === "queue.process" ? "job" : r().op === "graphql.execute" ? "gql" : "web"} tone="accent" />
                              <Text style={{ color: isSelected() ? "#ffffff" : PALETTE.text, fontSize: 13, fontWeight: "600", numberOfLines: 1, flex: 1 }}>
                                {r().transaction}
                              </Text>
                            </View>
                            <Text style={{ width: 66, color: PALETTE.text, fontSize: 12 }}>{`${r().rpm} / ${r().count}`}</Text>
                            <Text style={{ width: 88, color: PALETTE.text, fontSize: 12, fontWeight: "600" }}>{`${fmtMs(r().p50_ms)} / ${fmtMs(r().p95_ms)}ms`}</Text>
                            <Text style={{ width: 82, color: PALETTE.muted, fontSize: 12 }}>{`${(r().apdex ?? 1).toFixed(2)} / ${((r().user_misery ?? 0) * 100).toFixed(0)}%`}</Text>
                            <View style={{ width: 106 }}>
                              <BreakdownBar b={r().breakdown_ms} width={100} height={8} />
                            </View>
                            <View style={{ width: 130, flexDirection: "row", alignItems: "center", justifyContent: "flex-end", gap: 5 }}>
                              <If when={r().n_plus_one_count > 0}>
                                <Badge label={`N+1`} tone="warn" />
                              </If>
                              <If when={r().error_count > 0}>
                                <Badge label={`Err ${r().error_count}`} tone="err" />
                              </If>
                              <Text style={{ color: PALETTE.accent, fontSize: 12, fontWeight: "700" }}>{String(r().impact_score)}</Text>
                            </View>
                          </>
                        </If>
                      }
                    >
                      {/* Compact Left-Rail card (never overflows 310px–370px rail) */}
                      <>
                        <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 6 }}>
                          <Text
                            style={{
                              color: isSelected() ? "#ffffff" : PALETTE.text,
                              fontSize: 12.5,
                              fontWeight: "700",
                              numberOfLines: 1,
                              flex: 1,
                            }}
                          >
                            {r().transaction}
                          </Text>
                          <Text style={{ color: PALETTE.accent, fontSize: 12, fontWeight: "700" }}>{String(r().impact_score)}</Text>
                        </View>
                        <View style={{ flexDirection: "row", alignItems: "center", gap: 5, flexWrap: "wrap" }}>
                          <Badge label={r().platform || "unknown"} tone="accent" />
                          <Text style={{ color: PALETTE.muted, fontSize: 10.5 }}>{`${r().op}`}</Text>
                          <If when={r().n_plus_one_count > 0}>
                            <Badge label={`N+1 ${r().n_plus_one_count}`} tone="warn" />
                          </If>
                          <If when={r().error_count > 0}>
                            <Badge label={`Err ${r().error_count}`} tone="err" />
                          </If>
                        </View>
                        <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 6 }}>
                          <Text style={{ color: PALETTE.muted, fontSize: 10.5, numberOfLines: 1, flex: 1 }}>
                            {`${r().rpm} rpm · p95 ${fmtMs(r().p95_ms)}ms · ${r().count} reqs`}
                          </Text>
                          <BreakdownBar b={r().breakdown_ms} width={48} height={6} />
                        </View>
                      </>
                    </If>
                  </View>

                  <If when={Boolean(props.renderInlineDetail) && isSelected()}>
                    {() => props.renderInlineDetail!(r().transaction)}
                  </If>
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
  loading?: () => boolean;
  selectedTx?: () => string | null;
  showEmptyState?: () => boolean;
  latencyRange: () => "full" | "fastest" | "slowest";
  expandedNodeId: () => number | null;
  selectedTraceNode: () => TraceNodeDetail | null;
  sectionTab?: () => DetailSectionTab;
  pinned?: () => boolean;
  scrollRef?: (el: ScrollRef) => void;
  closeLabel?: () => string;
  onChangeSectionTab?: (tab: DetailSectionTab) => void;
  onChangeAggregateSlice: (range: "full" | "fastest" | "slowest", nodeId: number | null) => void;
  onInspectTraceNode: (nodeId: number) => void;
  onClose: () => void;
  onSelectTrace: (eventId: string) => void;
}) {
  const expandedSqlFp = signal<string | null>(null);
  const localSectionTab = signal<DetailSectionTab>("overview");
  const activeTab = () => (props.sectionTab ? props.sectionTab() : localSectionTab());
  const setActiveTab = (t: DetailSectionTab) => {
    if (props.onChangeSectionTab) props.onChangeSectionTab(t);
    else localSectionTab.set(t);
  };
  const isPinned = () => Boolean(props.pinned?.());
  const closeText = () => props.closeLabel?.() ?? (isPinned() ? "Overview" : "Close Detail");

  const showOverview = () => activeTab() === "overview" || activeTab() === "all";
  const showAggregate = () => activeTab() === "aggregate" || activeTab() === "all";
  const showSql = () => activeTab() === "sql" || activeTab() === "all";
  const showHotspots = () => activeTab() === "hotspots" || activeTab() === "all";

  return (
    <View style={isPinned() ? { flex: 1 } : undefined}>
      <If when={Boolean(props.showEmptyState?.()) && !props.loading?.() && props.detail() === null}>
        <View style={isPinned() ? { padding: 18 } : undefined}>
          <Card gap={8}>
            <Text style={{ color: PALETTE.text, fontSize: 15, fontWeight: "700" }}>Select an Endpoint</Text>
            <Text style={{ color: PALETTE.muted, fontSize: 12 }}>
              Choose any endpoint from the list to inspect its latency distribution, exemplar traces, aggregate hot path, and SQL call stacks.
            </Text>
          </Card>
        </View>
      </If>

      <If when={Boolean(props.loading?.()) && props.detail() === null}>
        <View style={isPinned() ? { padding: 18 } : undefined}>
          <Card gap={10}>
            <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
              <Text style={{ color: PALETTE.text, fontSize: 15, fontWeight: "700" }}>
                {`Loading ${props.selectedTx?.() ?? "endpoint"}...`}
              </Text>
              <ActionBtn label={closeText()} small onPress={props.onClose} testID="close-endpoint-detail-loading" />
            </View>
            <Text style={{ color: PALETTE.muted, fontSize: 12 }}>
              Fetching latency distribution, exemplar traces, aggregate tree, and SQL spans...
            </Text>
          </Card>
        </View>
      </If>

      <If when={props.detail() !== null}>
        {() => {
          const d = () => props.detail()!;
          const topAggPreview = () => (d().aggregate_trace?.nodes ?? []).slice(0, 6);

          const headerBlock = (
            <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
              <View style={{ flexDirection: "row", alignItems: "center", gap: 8, flexWrap: "wrap", flex: 1 }}>
                <Text style={{ color: PALETTE.text, fontSize: 17, fontWeight: "700" }}>{d().transaction}</Text>
                <Badge label={d().platform || "unknown"} tone="accent" />
                <If when={Boolean(props.loading?.())}>
                  <Badge label="Refreshing..." tone="warn" />
                </If>
                <If when={(d().profile_count ?? 0) > 0}>
                  <Badge label={`${d().profile_count} profiles`} tone="ok" />
                </If>
              </View>
              <ActionBtn label={closeText()} small onPress={props.onClose} testID="close-endpoint-detail" />
            </View>
          );

          const subTabsBar = (
            <View
              style={{
                flexDirection: "row",
                flexWrap: "wrap",
                gap: 6,
                paddingBottom: isPinned() ? 0 : 10,
                borderBottomColor: PALETTE.border,
                borderBottomWidth: isPinned() ? 0 : 1,
              }}
            >
              <ActionBtn
                label={`Overview & Traces (${d().traces.length})`}
                small
                active={activeTab() === "overview"}
                onPress={() => setActiveTab("overview")}
                testID="detail-subtab-overview"
              />
              <ActionBtn
                label={`Aggregate Trace (${d().aggregate_trace?.nodes?.length ?? 0})`}
                small
                active={activeTab() === "aggregate"}
                onPress={() => setActiveTab("aggregate")}
                testID="detail-subtab-aggregate"
              />
              <ActionBtn
                label={`SQL Queries (${d().sql_queries.length})`}
                small
                active={activeTab() === "sql"}
                onPress={() => setActiveTab("sql")}
                testID="detail-subtab-sql"
              />
              <ActionBtn
                label={`Hotspots (${d().top_functions?.length ?? 0})`}
                small
                active={activeTab() === "hotspots"}
                onPress={() => setActiveTab("hotspots")}
                testID="detail-subtab-hotspots"
              />
              <ActionBtn
                label="All Stacked"
                small
                active={activeTab() === "all"}
                onPress={() => setActiveTab("all")}
                testID="detail-subtab-all"
              />
            </View>
          );

          const kpisBlock = (
            <View style={{ flexDirection: "row", flexWrap: "wrap", gap: 10 }}>
              <KpiCard label="Requests / Apdex" value={`${d().count} / ${(d().apdex ?? 1).toFixed(2)}`} sub={`${d().rpm} rpm`} />
              <KpiCard
                label="p50 / p95 / p99"
                value={`${fmtMs(d().p50_ms)} / ${fmtMs(d().p95_ms)} / ${fmtMs(d().p99_ms)} ms`}
                sub={`Mean ${fmtMs(d().mean_ms)} ms`}
              />
              <KpiCard
                label="Breakdown (DB / View / App)"
                value={`${fmtMs(d().breakdown_ms.db)} / ${fmtMs(d().breakdown_ms.view)} / ${fmtMs(d().breakdown_ms.app)} ms`}
                sub={`Cache ${fmtMs(d().breakdown_ms.cache)}ms · HTTP ${fmtMs(d().breakdown_ms.http)}ms`}
              />
              <KpiCard
                label="User Misery / Avg Allocs"
                value={`${((d().user_misery ?? 0) * 100).toFixed(1)}%`}
                sub={`${d().avg_allocations} ruby allocs`}
              />
            </View>
          );

          const sectionsBlock = (
            <View style={{ gap: 14 }}>

              <If when={showOverview()}>
                <View style={{ gap: 14 }}>
                  <View style={{ flexDirection: "row", flexWrap: "wrap", gap: 16 }}>
                    <View style={{ flex: 1, minWidth: 260, gap: 8 }}>
                      <Text style={{ color: PALETTE.text, fontSize: 14, fontWeight: "700" }}>Latency Distribution (ms)</Text>
                      <View style={{ backgroundColor: PALETTE.surface2, borderColor: PALETTE.border, borderWidth: 1, borderRadius: 8, padding: 12 }}>
                        <HistogramBars buckets={() => d().histogram} />
                      </View>
                    </View>

                    <View style={{ flex: 1, minWidth: 300, gap: 8 }}>
                      <Text style={{ color: PALETTE.text, fontSize: 14, fontWeight: "700" }}>
                        Recent Exemplar Traces (Click to Open Sequence &amp; Flamegraph)
                      </Text>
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
                                  <Text style={{ color: PALETTE.text, fontSize: 12, fontWeight: "600" }}>{`${fmtMs(t().duration_ms)} ms`}</Text>
                                </View>
                                <Text style={{ color: PALETTE.muted, fontSize: 11 }}>{`${t().span_count} spans · ${t().status}`}</Text>
                              </View>
                            );
                          }}
                        </Each>
                      </View>
                    </View>
                  </View>

                  <If when={activeTab() === "overview" && topAggPreview().length > 0}>
                    <View
                      style={{
                        padding: 12,
                        borderRadius: 8,
                        backgroundColor: PALETTE.surface2,
                        borderColor: PALETTE.border,
                        borderWidth: 1,
                        gap: 8,
                      }}
                    >
                      <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
                        <Text style={{ color: PALETTE.text, fontSize: 13, fontWeight: "700" }}>
                          Top Hot Path Preview
                        </Text>
                        <ActionBtn
                          label={`Open Full Aggregate Trace (${d().aggregate_trace?.nodes?.length ?? 0} nodes)`}
                          small
                          primary
                          onPress={() => setActiveTab("aggregate")}
                          testID="preview-open-agg"
                        />
                      </View>
                      <View style={{ gap: 4 }}>
                        <Each of={topAggPreview()} key={(n) => `prev-${n.node_id}`}>
                          {(nodeAcc) => {
                            const n = () => nodeAcc();
                            return (
                              <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", gap: 8 }}>
                                <Text style={{ color: PALETTE.text, fontSize: 12, flex: 1, numberOfLines: 1 }}>
                                  {`${"  ".repeat(Math.min(3, n().depth))}[${n().category}] ${n().label}`}
                                </Text>
                                <Text style={{ color: PALETTE.muted, fontSize: 11 }}>
                                  {`${fmtMs(n().avg_duration_ms)}ms (${n().pct_of_trace}%)`}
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

              <If when={showAggregate() && Boolean(d().aggregate_trace)}>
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
                                  <View style={{ flex: 2, minWidth: 200, paddingLeft: indent, gap: 2 }}>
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
                                  <View style={{ flex: 1, minWidth: 90, height: 10, borderRadius: 4, backgroundColor: PALETTE.bg, overflow: "hidden" }}>
                                    <View style={{ width: pctBar, height: 10, backgroundColor: opColor(n().op) }} />
                                  </View>
                                  <View style={{ flexDirection: "row", alignItems: "center", gap: 8 }}>
                                    <View style={{ alignItems: "flex-end", minWidth: 110 }}>
                                      <Text style={{ color: PALETTE.text, fontSize: 12, fontWeight: "600" }}>{`${fmtMs(n().avg_duration_ms)} ms (${n().pct_of_trace}%)`}</Text>
                                      <Text style={{ color: PALETTE.muted, fontSize: 10 }}>{`self ${fmtMs(n().avg_self_ms)}ms · ${n().occurrence_pct}% occ`}</Text>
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
                                  {`when present ${fmtMs(nd().avg_when_present_ms)}ms · max ${nd().max_reps}x · ${nd().avg_allocations} allocs`}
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

              <If when={showHotspots()}>
                <View style={{ gap: 8 }}>
                  <Text style={{ color: PALETTE.text, fontSize: 14, fontWeight: "700" }}>
                    Method Hotspots (Aggregated StackProf / Profile Self Time)
                  </Text>
                  <If
                    when={(d().top_functions?.length ?? 0) > 0}
                    else={<Text style={{ color: PALETTE.muted, fontSize: 12 }}>No CPU/wall profiles aggregated in this window.</Text>}
                  >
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
                  </If>
                </View>
              </If>

              <If when={showSql()}>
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
                                  {`Total ${fmtMs(s().total_ms)} ms · Avg ${fmtMs(s().avg_ms)} ms`}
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
              </If>
            </View>
          );

          return isPinned() ? (
            <View style={{ flex: 1, backgroundColor: PALETTE.bg }} testID="endpoint-detail-pinned">
              <View
                style={{
                  paddingHorizontal: 18,
                  paddingTop: 14,
                  paddingBottom: 12,
                  backgroundColor: PALETTE.surface,
                  borderBottomColor: PALETTE.border,
                  borderBottomWidth: 1,
                  gap: 10,
                }}
              >
                {headerBlock}
                {subTabsBar}
              </View>
              <Scroll ref={props.scrollRef} style={{ flex: 1 }}>
                <View style={{ padding: 18, gap: 14 }}>
                  {kpisBlock}
                  {sectionsBlock}
                </View>
              </Scroll>
            </View>
          ) : (
            <Card gap={14}>
              {headerBlock}
              {kpisBlock}
              {subTabsBar}
              {sectionsBlock}
            </Card>
          );
        }}
      </If>
    </View>
  );
}

export function EndpointsRail(props: {
  items: () => EndpointItem[];
  projectLabel: () => string;
  windowLabel: () => string;
  selectedTx: () => string | null;
  sortBy: () => EndpointSortKey;
  onChangeSort: (sort: EndpointSortKey) => void;
  filterQuery: () => string;
  onFilterChange: (q: string) => void;
  onWidenWindow?: () => void;
  onSelectEndpoint: (txName: string) => void;
}) {
  const sortedAndFiltered = computed(() => {
    const q = props.filterQuery().trim().toLowerCase();
    const base = q
      ? props.items().filter(
          (r) =>
            r.transaction.toLowerCase().includes(q) ||
            (r.op ?? "").toLowerCase().includes(q) ||
            (r.platform ?? "").toLowerCase().includes(q),
        )
      : [...props.items()];

    const sortKey = props.sortBy();
    base.sort((a, b) => {
      if (sortKey === "p95") return (b.p95_ms ?? 0) - (a.p95_ms ?? 0);
      if (sortKey === "rpm") return (b.rpm ?? 0) - (a.rpm ?? 0);
      if (sortKey === "errors") return (b.error_rate ?? 0) - (a.error_rate ?? 0) || (b.error_count ?? 0) - (a.error_count ?? 0);
      return (b.impact_score ?? 0) - (a.impact_score ?? 0);
    });
    return base;
  });

  const sortChoices: Array<[EndpointSortKey, string]> = [
    ["impact", "Impact"],
    ["p95", "p95"],
    ["rpm", "RPM"],
    ["errors", "Err"],
  ];

  return (
    <View style={{ flex: 1, backgroundColor: PALETTE.bg }} testID="endpoints-rail">
      <View
        style={{
          padding: 12,
          gap: 8,
          backgroundColor: PALETTE.surface,
          borderBottomColor: PALETTE.border,
          borderBottomWidth: 1,
        }}
      >
        <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 8 }}>
          <Text style={{ color: PALETTE.text, fontSize: 13, fontWeight: "700" }}>
            {`Endpoints (${sortedAndFiltered().length}/${props.items().length})`}
          </Text>
          <Badge label={`${props.windowLabel()}`} tone="accent" />
        </View>

        <View style={{ flexDirection: "row", alignItems: "center", gap: 4, flexWrap: "wrap" }}>
          <Each of={sortChoices} key={(s) => s[0]}>
            {(s) => (
              <ActionBtn
                testID={`rail-sort-${s()[0]}`}
                label={s()[1]}
                small
                active={props.sortBy() === s()[0]}
                onPress={() => props.onChangeSort(s()[0])}
              />
            )}
          </Each>
        </View>

        <View style={{ flexDirection: "row", alignItems: "center", gap: 6 }}>
          <Input
            testID="endpoint-rail-filter-input"
            value={props.filterQuery()}
            onChange={({ value }) => props.onFilterChange(value)}
            placeholder="Filter transaction / op..."
            style={{ flex: 1, fontSize: 12, paddingVertical: 6 }}
          />
          <If when={props.filterQuery().trim().length > 0}>
            <ActionBtn label="Clear" small onPress={() => props.onFilterChange("")} />
          </If>
        </View>
      </View>

      <Scroll style={{ flex: 1 }}>
        <View style={{ padding: 10, gap: 6 }}>
          <If when={props.items().length === 0}>
            <Card gap={8}>
              <Text style={{ color: PALETTE.text, fontSize: 13, fontWeight: "700" }}>No endpoints in this window</Text>
              <Text style={{ color: PALETTE.muted, fontSize: 11 }}>{`${props.projectLabel()} · ${props.windowLabel()}`}</Text>
              <If when={Boolean(props.onWidenWindow)}>
                <View style={{ flexDirection: "row" }}>
                  <ActionBtn label="Expand to 30d" small primary onPress={() => props.onWidenWindow?.()} />
                </View>
              </If>
            </Card>
          </If>

          <If when={props.items().length > 0 && sortedAndFiltered().length === 0}>
            <Card gap={8}>
              <Text style={{ color: PALETTE.text, fontSize: 13, fontWeight: "700" }}>No matching endpoints</Text>
              <View style={{ flexDirection: "row" }}>
                <ActionBtn label="Reset Filter" small onPress={() => props.onFilterChange("")} />
              </View>
            </Card>
          </If>

          <Each of={sortedAndFiltered()} key={(r) => r.transaction}>
            {(row, idx) => {
              const r = () => row();
              const isSelected = () => props.selectedTx() === r().transaction;
              return (
                <View
                  testID={`endpoint-row-${idx()}`}
                  class="cursor-pointer"
                  hoverStyle={{ borderColor: PALETTE.accent }}
                  onPress={() => props.onSelectEndpoint(r().transaction)}
                  style={{
                    padding: 10,
                    borderRadius: 8,
                    backgroundColor: isSelected() ? "rgba(96,165,250,0.14)" : PALETTE.surface,
                    borderColor: isSelected() ? PALETTE.accent : PALETTE.border,
                    borderWidth: 1,
                    gap: 5,
                  }}
                >
                  <View style={{ flexDirection: "row", alignItems: "center", gap: 6 }}>
                    <Badge
                      label={r().op === "queue.process" ? "job" : r().op === "graphql.execute" ? "gql" : "web"}
                      tone={r().op === "queue.process" ? "muted" : r().op === "graphql.execute" ? "ok" : "accent"}
                    />
                    <Text
                      style={{
                        color: PALETTE.text,
                        fontSize: 12,
                        fontWeight: isSelected() ? "700" : "600",
                        flex: 1,
                        numberOfLines: 1,
                      }}
                    >
                      {r().transaction}
                    </Text>
                    <If when={r().n_plus_one_count > 0}>
                      <Badge label={`${r().n_plus_one_count} N+1`} tone="warn" />
                    </If>
                  </View>

                  <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", gap: 6 }}>
                    <Text style={{ color: PALETTE.muted, fontSize: 11 }}>
                      {`p95 ${fmtMs(r().p95_ms)}ms · ${r().rpm} rpm · ${r().count} req`}
                    </Text>
                    <BreakdownBar b={r().breakdown_ms} width={88} height={6} />
                  </View>
                </View>
              );
            }}
          </Each>
        </View>
      </Scroll>
    </View>
  );
}

export function WindowOverviewPanel(props: {
  items: () => EndpointItem[];
  projectLabel: () => string;
  windowLabel: () => string;
  onSelectEndpoint: (txName: string) => void;
  onWidenWindow?: () => void;
}) {
  const summary = computed(() => {
    const list = props.items();
    let totalReqs = 0;
    let totalRpm = 0;
    let maxP95 = 0;
    let totalErrors = 0;
    let totalN1 = 0;
    let sumImpact = 0;
    for (const r of list) {
      totalReqs += r.count ?? 0;
      totalRpm += r.rpm ?? 0;
      if ((r.p95_ms ?? 0) > maxP95) maxP95 = r.p95_ms ?? 0;
      totalErrors += r.error_count ?? 0;
      totalN1 += r.n_plus_one_count ?? 0;
      sumImpact += r.impact_score ?? 0;
    }
    const topOffenders = [...list]
      .sort((a, b) => (b.impact_score ?? 0) - (a.impact_score ?? 0))
      .slice(0, 6);
    return {
      count: list.length,
      totalReqs,
      totalRpm,
      maxP95,
      totalErrors,
      totalN1,
      avgImpact: list.length > 0 ? sumImpact / list.length : 0,
      topOffenders,
    };
  });

  return (
    <View style={{ flex: 1, backgroundColor: PALETTE.bg }} testID="window-overview-panel">
      <View
        style={{
          paddingHorizontal: 18,
          paddingVertical: 14,
          backgroundColor: PALETTE.surface,
          borderBottomColor: PALETTE.border,
          borderBottomWidth: 1,
          flexDirection: "row",
          alignItems: "center",
          justifyContent: "space-between",
          flexWrap: "wrap",
          gap: 8,
        }}
      >
        <View style={{ gap: 2 }}>
          <View style={{ flexDirection: "row", alignItems: "center", gap: 8 }}>
            <Text style={{ color: PALETTE.text, fontSize: 17, fontWeight: "700" }}>Window Triage Overview</Text>
            <Badge label="Workspace Reserved" tone="ok" />
          </View>
          <Text style={{ color: PALETTE.muted, fontSize: 12 }}>
            {`${props.projectLabel()} · ${props.windowLabel()} — select any endpoint on the left rail or pick a top hotspot below.`}
          </Text>
        </View>
        <BreakdownLegend />
      </View>

      <Scroll style={{ flex: 1 }}>
        <View style={{ padding: 18, gap: 16 }}>
          <If when={summary().count === 0}>
            <Card gap={10}>
              <Text style={{ color: PALETTE.text, fontSize: 15, fontWeight: "700" }}>No endpoint telemetry in this window</Text>
              <Text style={{ color: PALETTE.muted, fontSize: 12 }}>
                The inspector workspace stays docked here so selecting filters or widening the window updates cleanly without layout shifts.
              </Text>
              <If when={Boolean(props.onWidenWindow)}>
                <View style={{ flexDirection: "row" }}>
                  <ActionBtn label="Expand Window to 30d" small primary onPress={() => props.onWidenWindow?.()} />
                </View>
              </If>
            </Card>
          </If>

          <If when={summary().count > 0}>
            <View style={{ gap: 14 }}>
              <View style={{ flexDirection: "row", flexWrap: "wrap", gap: 10 }}>
                <KpiCard
                  label="Active Endpoints"
                  value={String(summary().count)}
                  sub={`${summary().totalReqs} requests recorded`}
                />
                <KpiCard
                  label="Peak Endpoint p95"
                  value={`${fmtMs(summary().maxP95)} ms`}
                  sub={`Window ${props.windowLabel()}`}
                />
                <KpiCard
                  label="Throughput / Impact"
                  value={`${summary().totalRpm.toFixed(1)} rpm`}
                  sub={`Mean impact ${summary().avgImpact.toFixed(2)}`}
                />
                <KpiCard
                  label="Errors / N+1 Reqs"
                  value={`${summary().totalErrors} / ${summary().totalN1}`}
                  sub="Aggregate window totals"
                />
              </View>

              <Card gap={10}>
                <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", flexWrap: "wrap", gap: 8 }}>
                  <Text style={{ color: PALETTE.text, fontSize: 14, fontWeight: "700" }}>
                    Top Impact Offenders (Click to Inspect)
                  </Text>
                  <Text style={{ color: PALETTE.muted, fontSize: 11 }}>Ranked by Impact Score</Text>
                </View>
                <View style={{ gap: 6 }}>
                  <Each of={summary().topOffenders} key={(r) => `hot-${r.transaction}`}>
                    {(row, idx) => {
                      const r = () => row();
                      return (
                        <View
                          testID={`overview-hot-${idx()}`}
                          class="cursor-pointer"
                          hoverStyle={{ borderColor: PALETTE.accent }}
                          onPress={() => props.onSelectEndpoint(r().transaction)}
                          style={{
                            padding: 12,
                            borderRadius: 8,
                            backgroundColor: PALETTE.surface2,
                            borderColor: PALETTE.border,
                            borderWidth: 1,
                            flexDirection: "row",
                            alignItems: "center",
                            justifyContent: "space-between",
                            gap: 10,
                            flexWrap: "wrap",
                          }}
                        >
                          <View style={{ flexDirection: "row", alignItems: "center", gap: 8, flex: 1, minWidth: 220 }}>
                            <Badge label={`#${idx() + 1}`} tone="accent" />
                            <Badge
                      label={r().op === "queue.process" ? "job" : r().op === "graphql.execute" ? "gql" : "web"}
                      tone={r().op === "queue.process" ? "muted" : r().op === "graphql.execute" ? "ok" : "accent"}
                    />
                            <Text style={{ color: PALETTE.text, fontSize: 13, fontWeight: "600", flex: 1, numberOfLines: 1 }}>
                              {r().transaction}
                            </Text>
                          </View>
                          <View style={{ flexDirection: "row", alignItems: "center", gap: 10 }}>
                            <BreakdownBar b={r().breakdown_ms} width={110} height={8} />
                            <Text style={{ color: PALETTE.muted, fontSize: 12 }}>
                              {`p95 ${fmtMs(r().p95_ms)}ms · ${r().rpm} rpm`}
                            </Text>
                            <Badge label="Inspect →" tone="ok" />
                          </View>
                        </View>
                      );
                    }}
                  </Each>
                </View>
              </Card>
            </View>
          </If>
        </View>
      </Scroll>
    </View>
  );
}
