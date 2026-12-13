import {
  batch,
  computed,
  mount,
  platform,
  Scroll,
  signal,
  Storage,
  Text,
  UrlScheme,
  View,
  windowSize,
} from "nsh";
import type { JSX, ScrollRef } from "nsh";
import { Button, Dialog, Input, ResizablePanel, ResizablePanelGroup } from "nsh/base";
import { Window } from "nsh/desktop";
import {
  apiRequest,
  ApiUnauthorizedError,
  inferDefaultServerUrl,
  normalizeBaseUrl,
  parseConnectUrl,
  readHostProxyConfig,
  STORAGE_TOKEN_KEY,
  STORAGE_URL_KEY,
} from "./src/api";
import {
  type DetailSectionTab,
  EndpointDetailStudio,
  EndpointsRail,
  type EndpointSortKey,
  EndpointsTable,
  WindowOverviewPanel,
} from "./src/EndpointStudio";
import { TraceStudio } from "./src/TraceStudio";
import type {
  DeployItem,
  EndpointDetail,
  EndpointItem,
  IssueItem,
  LogItem,
  LogPatternItem,
  MonitorItem,
  Project,
  QueueHealth,
  ReleaseItem,
  SqlQueryItem,
  TraceDetail,
  TraceNodeDetail,
} from "./src/types";
import { ActionBtn, Badge, Card, isInAppFrameLine, PALETTE } from "./src/ui";

type MainTab = "endpoints" | "n1" | "issues" | "logs" | "releases" | "monitors";

function SegTrack(props: { children: JSX.Element }) {
  return (
    <View
      style={{
        flexDirection: "row",
        alignItems: "center",
        gap: 2,
        padding: 2,
        borderRadius: 7,
        backgroundColor: PALETTE.bg,
        borderColor: PALETTE.border,
        borderWidth: 1,
      }}
    >
      {props.children}
    </View>
  );
}

function SegBtn(props: {
  label: string;
  active?: boolean;
  onPress: () => void;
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
        backgroundColor: props.active ? "rgba(91,140,255,0.22)" : "transparent",
        borderColor: props.active ? PALETTE.accent : "transparent",
        borderWidth: 1,
        borderRadius: 5,
        paddingHorizontal: 8,
        paddingVertical: 3,
      }}
    >
      <Text
        style={{
          color: props.active ? "#ffffff" : PALETTE.muted,
          fontSize: 11,
          fontWeight: props.active ? "700" : "500",
        }}
      >
        {props.label}
      </Text>
    </Button>
  );
}

function HeaderDivider() {
  return <View style={{ width: 1, height: 16, backgroundColor: PALETTE.border }} />;
}

function App() {
  const proxyCfg = readHostProxyConfig();
  const serverUrl = signal(proxyCfg.apiBase ?? inferDefaultServerUrl());
  const apiToken = signal("");
  const authOpen = signal(false);
  const authErr = signal("");
  const draftUrl = signal(serverUrl());
  const draftToken = signal("");

  const currentTab = signal<MainTab>("endpoints");
  const projects = signal<Project[]>([]);
  const projectId = signal(1);
  const windowMins = signal(1440);
  const opClass = signal<"all" | "web" | "browser" | "job">("all");
  const envFilter = signal("");
  const loading = signal(false);
  const statusMsg = signal("");
  const infoMsg = signal("");

  const endpoints = signal<EndpointItem[]>([]);
  const endpointFilter = signal("");
  const endpointSort = signal<EndpointSortKey>("impact");
  const selectedTx = signal<string | null>(null);
  const detailLoading = signal(false);
  const endpointDetail = signal<EndpointDetail | null>(null);
  const detailSectionTab = signal<DetailSectionTab>("overview");
  const aggRange = signal<"full" | "fastest" | "slowest">("full");
  const aggNodeId = signal<number | null>(null);
  const aggPinnedUntil = signal<number | null>(null);
  const traceNodeDetail = signal<TraceNodeDetail | null>(null);
  const traceDetail = signal<TraceDetail | null>(null);

  let detailScrollRef: ScrollRef | null = null;
  function resetDetailScroll() {
    queueMicrotask(() => {
      try {
        detailScrollRef?.scrollTo({ y: 0, animated: false });
      } catch {
        // Ignore if scroll container was unmounted cleanly.
      }
    });
  }

  const hasDetailOpen = computed(
    () => selectedTx() !== null || endpointDetail() !== null || traceDetail() !== null || detailLoading(),
  );
  const isWideViewport = computed(() => (windowSize()?.width ?? 1280) >= 1080);

  function closeAllDetail() {
    batch(() => {
      selectedTx.set(null);
      detailLoading.set(false);
      endpointDetail.set(null);
      traceNodeDetail.set(null);
      traceDetail.set(null);
    });
  }
  const n1Items = signal<SqlQueryItem[]>([]);
  const issues = signal<IssueItem[]>([]);
  const issueCategory = signal("");
  const issueStatus = signal("unresolved");
  const logsMode = signal<"stream" | "patterns">("stream");
  const logsLevel = signal("");
  const logsSearch = signal("");
  const logRows = signal<LogItem[]>([]);
  const logPatterns = signal<LogPatternItem[]>([]);
  const releases = signal<ReleaseItem[]>([]);
  const monitors = signal<MonitorItem[]>([]);

  const queueHealth = signal<QueueHealth | null>(null);
  const deploys = signal<DeployItem[]>([]);
  const unresolvedCounts = signal<{ errors: number; perf: number; total: number }>({
    errors: 0,
    perf: 0,
    total: 0,
  });
  const n1Count = signal(0);
  const monitorCounts = signal<{ total: number; failing: number }>({ total: 0, failing: 0 });
  const lastSyncedAt = signal<number | null>(null);
  const autoRefreshSec = signal<0 | 15 | 30 | 60>(0);
  const quickJumpQuery = signal("");
  let autoRefreshTimer: ReturnType<typeof setInterval> | null = null;

  const knownEnvs = computed(() => {
    const seen = new Set<string>();
    for (const d of deploys()) {
      if (d.environment) seen.add(d.environment);
    }
    for (const r of releases()) {
      if (r.environment) seen.add(r.environment);
    }
    if (envFilter().trim()) seen.add(envFilter().trim());
    return [...seen].sort((a, b) => {
      if (a === "production") return -1;
      if (b === "production") return 1;
      return a.localeCompare(b);
    });
  });

  const latestDeploy = computed(() => {
    const env = envFilter().trim();
    const list = deploys()
      .filter((d) => !env || d.environment === env)
      .slice()
      .sort((a, b) => (b.last_seen_ms || b.deployed_at_ms) - (a.last_seen_ms || a.deployed_at_ms));
    return list[0] ?? null;
  });

  const pipelineStatus = computed<"ok" | "warn" | "err" | "muted">(() => {
    if (statusMsg()) return "err";
    const q = queueHealth();
    if (q !== null) {
      if (!q.worker_alive || !q.apm_alive) return "err";
      if (q.indexing_errors_since_start > 0 || q.pending_events > 50) return "warn";
    }
    if (lastSyncedAt() !== null) return "ok";
    return "muted";
  });

  function shortServerHost(): string {
    return serverUrl().replace(/^https?:\/\//i, "").replace(/\/+$/, "") || "disconnected";
  }

  function formatSyncTime(ts: number | null): string {
    if (!ts) return "Refresh";
    const d = new Date(ts);
    const hh = String(d.getHours()).padStart(2, "0");
    const mm = String(d.getMinutes()).padStart(2, "0");
    const ss = String(d.getSeconds()).padStart(2, "0");
    return `${hh}:${mm}:${ss}`;
  }

  function cycleAutoRefresh() {
    const order: Array<0 | 15 | 30 | 60> = [0, 15, 30, 60];
    const next = order[(order.indexOf(autoRefreshSec()) + 1) % order.length];
    autoRefreshSec.set(next);
    if (autoRefreshTimer !== null) {
      clearInterval(autoRefreshTimer);
      autoRefreshTimer = null;
    }
    if (next > 0) {
      autoRefreshTimer = setInterval(() => {
        if (!loading() && !authOpen()) {
          loadTabData({ autoWiden: false, refreshOpenDetail: true });
        }
      }, next * 1000);
    }
  }

  async function handleQuickTraceJump(raw: string) {
    const clean = raw.trim().replace(/^(trace|event)=/i, "").trim();
    if (!clean) return;
    currentTab.set("endpoints");
    await openTraceDetail(clean);
    if (traceDetail() !== null) {
      quickJumpQuery.set("");
    }
  }

  function timeRange(mins = windowMins()) {
    const until = Date.now();
    return { since: until - mins * 60_000, until };
  }

  function activeProjectLabel(): string {
    const cur = projects().find((p) => p.id === projectId());
    return cur ? `${cur.id}:${cur.slug}` : `project ${projectId()}`;
  }

  function activeWindowLabel(): string {
    return windowChoices.find((w) => w[0] === windowMins())?.[1] ?? `${windowMins()}m`;
  }

  async function callApi<T>(path: string, opts?: { method?: string; body?: unknown }): Promise<T> {
    try {
      return await apiRequest<T>(serverUrl(), apiToken(), path, {
        ...opts,
        proxyAuth: proxyCfg.proxyAuth,
      });
    } catch (err) {
      if (err instanceof ApiUnauthorizedError) {
        if (proxyCfg.proxyAuth) {
          statusMsg.set("Unauthorized via host proxy (verify host session or server API token).");
        } else {
          authErr.set("Unauthorized: check your API read token (`oxiscope config`).");
          authOpen.set(true);
        }
      }
      throw err;
    }
  }

  async function loadTabData(opts?: {
    autoWiden?: boolean;
    preferNonEmptyProject?: boolean;
    refreshOpenDetail?: boolean;
  }) {
    if (!proxyCfg.proxyAuth && !apiToken().trim()) {
      authOpen.set(true);
      return;
    }
    const autoWiden = opts?.autoWiden ?? false;
    const preferNonEmptyProject = opts?.preferNonEmptyProject ?? false;
    loading.set(true);
    statusMsg.set("");
    try {
      const projRes = await callApi<{ items: Project[] }>("/api/v1/projects");
      projects.set(projRes.items ?? []);
      if (
        projRes.items?.length &&
        !projRes.items.some((p) => p.id === projectId())
      ) {
        projectId.set(projRes.items[0].id);
      }

      const { since, until } = timeRange();
      const env = envFilter().trim();
      const envQs = env ? `&environment=${encodeURIComponent(env)}` : "";
      const tab = currentTab();

      if (tab === "endpoints") {
        const res = await callApi<{ items: EndpointItem[] }>(
          `/api/v1/apm/endpoints?project_id=${projectId()}&op_class=${opClass()}&since_ms=${since}&until_ms=${until}&sort=impact&limit=50${envQs}`,
        );
        let items = res.items ?? [];
        if (items.length === 0 && preferNonEmptyProject && projectId() === 1 && (projRes.items?.length ?? 0) > 1) {
          const candidate = projRes.items.find((p) => p.slug !== "default" && p.id !== projectId());
          if (candidate) {
            const candRes = await callApi<{ items: EndpointItem[] }>(
              `/api/v1/apm/endpoints?project_id=${candidate.id}&op_class=${opClass()}&since_ms=${since}&until_ms=${until}&sort=impact&limit=50${envQs}`,
            );
            let candItems = candRes.items ?? [];
            let widenedTo30d = false;
            if (candItems.length === 0 && windowMins() < 43200) {
              const { since: sinceWide, until: untilWide } = timeRange(43200);
              const wideCandRes = await callApi<{ items: EndpointItem[] }>(
                `/api/v1/apm/endpoints?project_id=${candidate.id}&op_class=${opClass()}&since_ms=${sinceWide}&until_ms=${untilWide}&sort=impact&limit=50${envQs}`,
              );
              if ((wideCandRes.items ?? []).length > 0) {
                candItems = wideCandRes.items ?? [];
                widenedTo30d = true;
              }
            }
            if (candItems.length > 0) {
              batch(() => {
                projectId.set(candidate.id);
                if (widenedTo30d) windowMins.set(43200);
                items = candItems;
                infoMsg.set(
                  widenedTo30d
                    ? `Switched to active project ${candidate.id}:${candidate.slug} and expanded window to 30d.`
                    : `Switched to active project ${candidate.id}:${candidate.slug}.`,
                );
              });
            }
          }
        }
        if (items.length === 0 && autoWiden && windowMins() < 43200) {
          const { since: sinceWide, until: untilWide } = timeRange(43200);
          const wideRes = await callApi<{ items: EndpointItem[] }>(
            `/api/v1/apm/endpoints?project_id=${projectId()}&op_class=${opClass()}&since_ms=${sinceWide}&until_ms=${untilWide}&sort=impact&limit=50${envQs}`,
          );
          if ((wideRes.items ?? []).length > 0) {
            items = wideRes.items ?? [];
            windowMins.set(43200);
            infoMsg.set("Window auto-expanded to 30d to display recorded traffic.");
          }
        }
        endpoints.set(items);
        if (selectedTx() !== null) {
          if (!items.some((e) => e.transaction === selectedTx())) {
            closeAllDetail();
          } else if (opts?.refreshOpenDetail) {
            await openEndpointDetail(selectedTx()!);
          }
        }
      } else if (tab === "n1") {
        const res = await callApi<{ items: SqlQueryItem[] }>(
          `/api/v1/apm/n-plus-one?project_id=${projectId()}&since_ms=${since}&until_ms=${until}&limit=50${envQs}`,
        );
        const rows = res.items ?? [];
        n1Items.set(rows);
        n1Count.set(rows.length);
      } else if (tab === "issues") {
        const catQs = issueCategory() ? `&category=${encodeURIComponent(issueCategory())}` : "";
        const stQs = issueStatus() ? `&status=${encodeURIComponent(issueStatus())}` : "";
        const res = await callApi<{ items: IssueItem[] }>(
          `/api/v1/issues?project_id=${projectId()}&limit=50&offset=0${catQs}${stQs}`,
        );
        issues.set(res.items ?? []);
      } else if (tab === "logs") {
        const lvlQs = logsLevel() ? `&level=${encodeURIComponent(logsLevel())}` : "";
        if (logsMode() === "patterns") {
          const res = await callApi<{ items: LogPatternItem[] }>(
            `/api/v1/logs/patterns?project_id=${projectId()}&since_ms=${since}&until_ms=${until}&limit=50${lvlQs}${envQs}`,
          );
          logPatterns.set(res.items ?? []);
        } else {
          const q = logsSearch().trim();
          const qParam = q
            ? /^[0-9a-fA-F]{16,32}$/.test(q)
              ? `&trace_id=${encodeURIComponent(q)}`
              : `&search=${encodeURIComponent(q)}`
            : "";
          const res = await callApi<{ items: LogItem[] }>(
            `/api/v1/logs?project_id=${projectId()}&since_ms=${since}&until_ms=${until}&limit=50${lvlQs}${envQs}${qParam}`,
          );
          logRows.set(res.items ?? []);
        }
      } else if (tab === "releases") {
        const res = await callApi<{ items: ReleaseItem[] }>(
          `/api/v1/releases?project_id=${projectId()}&since_ms=${since}&until_ms=${until}&limit=50${envQs}`,
        );
        releases.set(res.items ?? []);
      } else {
        const res = await callApi<{ items: MonitorItem[] }>(
          `/api/v1/monitors?project_id=${projectId()}&limit=50${envQs}`,
        );
        const rows = res.items ?? [];
        monitors.set(rows);
        monitorCounts.set({
          total: rows.length,
          failing: rows.filter((m) => m.last_status !== "ok" && m.last_status !== "in_progress").length,
        });
      }

      const settledRange = timeRange();
      const pid = projectId();
      await Promise.allSettled([
        callApi<QueueHealth>("/api/v1/queue").then((q) => queueHealth.set(q)),
        callApi<{ items: DeployItem[] }>(
          `/api/v1/deploys?project_id=${pid}&since_ms=${settledRange.until - 30 * 86400_000}&until_ms=${settledRange.until}&limit=25`,
        ).then((r) => deploys.set(r.items ?? [])),
        callApi<{ items: IssueItem[] }>(
          `/api/v1/issues?project_id=${pid}&status=unresolved&limit=100`,
        ).then((r) => {
          const list = r.items ?? [];
          let errors = 0;
          let perf = 0;
          for (const it of list) {
            if (it.category === "error") errors += 1;
            else if (it.category === "performance") perf += 1;
          }
          unresolvedCounts.set({ errors, perf, total: list.length });
        }),
        ...(tab !== "n1"
          ? [
              callApi<{ items: SqlQueryItem[] }>(
                `/api/v1/apm/n-plus-one?project_id=${pid}&since_ms=${settledRange.since}&until_ms=${settledRange.until}&limit=50${envQs}`,
              ).then((r) => n1Count.set((r.items ?? []).length)),
            ]
          : []),
        ...(tab !== "monitors"
          ? [
              callApi<{ items: MonitorItem[] }>(
                `/api/v1/monitors?project_id=${pid}&limit=50${envQs}`,
              ).then((r) => {
                const list = r.items ?? [];
                monitorCounts.set({
                  total: list.length,
                  failing: list.filter((m) => m.last_status !== "ok" && m.last_status !== "in_progress").length,
                });
              }),
            ]
          : []),
      ]);
      lastSyncedAt.set(Date.now());
    } catch (err) {
      statusMsg.set(String(err));
    } finally {
      loading.set(false);
    }
  }

  async function openEndpointDetail(
    txName: string,
    opts?: { range?: "full" | "fastest" | "slowest"; nodeId?: number | null; pinnedUntil?: number | null },
  ) {
    const isNewTx = selectedTx() !== txName && opts?.nodeId === undefined && opts?.pinnedUntil === undefined;
    batch(() => {
      selectedTx.set(txName);
      detailLoading.set(true);
      if (isNewTx) {
        traceDetail.set(null);
        traceNodeDetail.set(null);
      }
    });
    if (isNewTx) {
      resetDetailScroll();
    }
    const range = opts?.range ?? "full";
    const nodeId = opts?.nodeId ?? null;
    try {
      const { since, until } = timeRange();
      const effectiveUntil = opts?.pinnedUntil ?? until;
      const env = envFilter().trim();
      const envQs = env ? `&environment=${encodeURIComponent(env)}` : "";
      const rangeQs = `&latency_range=${range}`;
      const nodeQs = nodeId !== null ? `&node_id=${nodeId}` : "";
      const detail = await callApi<EndpointDetail>(
        `/api/v1/apm/endpoints/detail?project_id=${projectId()}&transaction=${encodeURIComponent(txName)}&since_ms=${since}&until_ms=${effectiveUntil}${envQs}${rangeQs}${nodeQs}`,
      );
      if (selectedTx() !== txName) return;
      batch(() => {
        aggRange.set(range);
        aggNodeId.set(nodeId);
        aggPinnedUntil.set(detail.aggregate_trace?.pinned_until_ms ?? effectiveUntil);
        traceNodeDetail.set(null);
        endpointDetail.set(detail);
        detailLoading.set(false);
      });
    } catch (err) {
      detailLoading.set(false);
      statusMsg.set(String(err));
    }
  }

  async function openTraceNodeDetail(nodeId: number) {
    const cur = endpointDetail();
    if (!cur) return;
    try {
      const { since, until } = timeRange();
      const effectiveUntil = aggPinnedUntil() ?? cur.aggregate_trace?.pinned_until_ms ?? until;
      const env = envFilter().trim();
      const envQs = env ? `&environment=${encodeURIComponent(env)}` : "";
      const node = await callApi<TraceNodeDetail>(
        `/api/v1/apm/endpoints/trace-node?project_id=${projectId()}&transaction=${encodeURIComponent(cur.transaction)}&latency_range=${aggRange()}&node_id=${nodeId}&since_ms=${since}&until_ms=${effectiveUntil}${envQs}`,
      );
      traceNodeDetail.set(node);
    } catch (err) {
      statusMsg.set(String(err));
    }
  }

  async function openTraceDetail(eventOrTraceId: string) {
    try {
      const tr = await callApi<TraceDetail>(
        `/api/v1/apm/traces/${encodeURIComponent(eventOrTraceId)}`,
      );
      traceDetail.set(tr);
      resetDetailScroll();
    } catch (err) {
      statusMsg.set(String(err));
    }
  }

  async function updateIssue(id: string, status: string) {
    await callApi(`/api/v1/issues/${encodeURIComponent(id)}`, {
      method: "PATCH",
      body: { status },
    });
    await loadTabData();
  }

  async function applyConnection() {
    const cleanUrl = normalizeBaseUrl(draftUrl());
    const cleanTok = draftToken().trim();
    if (!cleanUrl || !cleanTok) {
      authErr.set("Both server URL and API token are required.");
      return;
    }
    batch(() => {
      serverUrl.set(cleanUrl);
      apiToken.set(cleanTok);
      authErr.set("");
      authOpen.set(false);
    });
    await Storage.setItem(STORAGE_URL_KEY, cleanUrl);
    await Storage.setItem(STORAGE_TOKEN_KEY, cleanTok);
    await loadTabData({ autoWiden: true, preferNonEmptyProject: true });
  }

  // Bootstrap connection from host proxy config, URL fragment (#token=... / oxiscope://connect?...), or persisted Storage.
  (async () => {
    if (proxyCfg.proxyAuth) {
      serverUrl.set(proxyCfg.apiBase ?? inferDefaultServerUrl());
      await loadTabData({ autoWiden: true, preferNonEmptyProject: true });
      return;
    }

    const [savedUrl, savedToken] = await Promise.all([
      Storage.getItem(STORAGE_URL_KEY),
      Storage.getItem(STORAGE_TOKEN_KEY),
    ]);
    const fromUrl = parseConnectUrl(UrlScheme.url());
    const effectiveUrl = fromUrl.url ?? savedUrl ?? inferDefaultServerUrl();
    const effectiveToken = fromUrl.token ?? savedToken ?? "";

    batch(() => {
      serverUrl.set(effectiveUrl);
      apiToken.set(effectiveToken);
      draftUrl.set(effectiveUrl);
      draftToken.set(effectiveToken);
    });

    if (fromUrl.token) await Storage.setItem(STORAGE_TOKEN_KEY, fromUrl.token);
    if (fromUrl.url) await Storage.setItem(STORAGE_URL_KEY, fromUrl.url);
    if (platform.os === "web" && fromUrl.cleanedWebUrl) {
      try {
        UrlScheme.setUrl(fromUrl.cleanedWebUrl, { history: "replace" });
      } catch {
        // Ignore if origin differs under headless/test host.
      }
    }
    if (effectiveToken) {
      await loadTabData({ autoWiden: true, preferNonEmptyProject: true });
    } else {
      authOpen.set(true);
    }
  })();

  UrlScheme.on("open", async ({ url }) => {
    const parsed = parseConnectUrl(url);
    if (parsed.url) {
      serverUrl.set(parsed.url);
      draftUrl.set(parsed.url);
      await Storage.setItem(STORAGE_URL_KEY, parsed.url);
    }
    if (parsed.token) {
      apiToken.set(parsed.token);
      draftToken.set(parsed.token);
      await Storage.setItem(STORAGE_TOKEN_KEY, parsed.token);
      authOpen.set(false);
      await loadTabData({ autoWiden: true, preferNonEmptyProject: true });
    }
  });

  const navTabs: Array<[MainTab, string]> = [
    ["endpoints", "Endpoints"],
    ["n1", "N+1 SQL"],
    ["issues", "Issues"],
    ["logs", "Logs"],
    ["releases", "Releases"],
    ["monitors", "Monitors"],
  ];

  const windowChoices: Array<[number, string]> = [
    [15, "15m"],
    [60, "1h"],
    [360, "6h"],
    [1440, "24h"],
    [10080, "7d"],
    [43200, "30d"],
  ];

  const opChoices: Array<["all" | "web" | "browser" | "job", string]> = [
    ["all", "All"],
    ["web", "Web"],
    ["browser", "Browser"],
    ["job", "Jobs"],
  ];

  function renderActiveDetailContent() {
    return (
      <View style={{ gap: 14 }}>
        <If
          when={traceDetail() !== null}
          else={
            <EndpointDetailStudio
              detail={endpointDetail}
              loading={detailLoading}
              selectedTx={selectedTx}
              latencyRange={aggRange}
              expandedNodeId={aggNodeId}
              selectedTraceNode={traceNodeDetail}
              sectionTab={detailSectionTab}
              onChangeSectionTab={(t) => {
                detailSectionTab.set(t);
                resetDetailScroll();
              }}
              onChangeAggregateSlice={(range, nodeId) => {
                const tx = endpointDetail()?.transaction;
                if (tx) {
                  openEndpointDetail(tx, {
                    range,
                    nodeId,
                    pinnedUntil: aggPinnedUntil(),
                  });
                }
              }}
              onInspectTraceNode={(nodeId) => openTraceNodeDetail(nodeId)}
              onClose={closeAllDetail}
              onSelectTrace={(ev) => openTraceDetail(ev)}
            />
          }
        >
          <TraceStudio
            trace={traceDetail}
            backLabel={() =>
              endpointDetail()?.transaction ? `← Back to ${endpointDetail()!.transaction}` : "← Back"
            }
            onBackToEndpoint={
              endpointDetail() !== null
                ? () => {
                    traceDetail.set(null);
                    resetDetailScroll();
                  }
                : undefined
            }
            onClose={() => {
              traceDetail.set(null);
              resetDetailScroll();
            }}
          />
        </If>
      </View>
    );
  }

  function tabLabel(tab: MainTab, base: string): string {
    switch (tab) {
      case "endpoints":
        return endpoints().length > 0 ? `${base} (${endpoints().length})` : base;
      case "n1":
        return n1Count() > 0 ? `${base} (${n1Count()})` : base;
      case "issues":
        return unresolvedCounts().total > 0 ? `${base} (${unresolvedCounts().total})` : base;
      case "releases": {
        const n = Math.max(releases().length, deploys().length);
        return n > 0 ? `${base} (${n})` : base;
      }
      case "monitors": {
        const mc = monitorCounts();
        if (mc.failing > 0) return `${base} (${mc.failing}!)`;
        return mc.total > 0 ? `${base} (${mc.total})` : base;
      }
      default:
        return base;
    }
  }

  const pipelineDotColor = () => {
    switch (pipelineStatus()) {
      case "ok":
        return PALETTE.ok;
      case "warn":
        return PALETTE.warn;
      case "err":
        return PALETTE.danger;
      default:
        return PALETTE.muted;
    }
  };

  return (
    <View style={{ flex: 1, backgroundColor: PALETTE.bg }}>
      <View
        testID="app-header"
        style={{
          backgroundColor: PALETTE.surface,
          borderBottomColor: PALETTE.border,
          borderBottomWidth: 1,
          paddingHorizontal: 16,
          paddingVertical: 10,
          gap: 8,
        }}
      >
        {/* Row 1: Operational Scope (Left) + Trace Jump / Time Window / Sync / Host (Right) */}
        <View
          testID="header-row-1"
          style={{
            flexDirection: "row",
            alignItems: "center",
            justifyContent: "space-between",
            flexWrap: "wrap",
            gap: 10,
          }}
        >
          <View style={{ flexDirection: "row", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
            <View style={{ flexDirection: "row", alignItems: "center", gap: 7 }}>
              <View
                testID="pipeline-status-dot"
                style={{
                  width: 8,
                  height: 8,
                  borderRadius: 999,
                  backgroundColor: pipelineDotColor(),
                }}
              />
              <Text style={{ color: PALETTE.text, fontSize: 16, fontWeight: "700" }}>Oxiscope</Text>
            </View>

            <If when={projects().length > 0}>
              <View style={{ flexDirection: "row", alignItems: "center", gap: 6 }}>
                <HeaderDivider />
                <Text style={{ color: PALETTE.muted, fontSize: 11 }}>Project</Text>
                <SegTrack>
                  <Each of={projects()} key={(p) => p.id}>
                    {(p) => (
                      <SegBtn
                        testID={`project-btn-${p().id}`}
                        label={projects().length === 1 ? p().slug : `${p().id}:${p().slug}`}
                        active={projectId() === p().id}
                        onPress={() => {
                          projectId.set(p().id);
                          closeAllDetail();
                          infoMsg.set("");
                          loadTabData({ autoWiden: true });
                        }}
                      />
                    )}
                  </Each>
                </SegTrack>
              </View>
            </If>

            <If when={knownEnvs().length > 0}>
              <View style={{ flexDirection: "row", alignItems: "center", gap: 6 }}>
                <HeaderDivider />
                <Text style={{ color: PALETTE.muted, fontSize: 11 }}>Env</Text>
                <SegTrack>
                  <SegBtn
                    testID="env-btn-all"
                    label="All"
                    active={envFilter().trim() === ""}
                    onPress={() => {
                      envFilter.set("");
                      loadTabData({ autoWiden: false, refreshOpenDetail: true });
                    }}
                  />
                  <Each of={knownEnvs()} key={(e) => e}>
                    {(e) => (
                      <SegBtn
                        testID={`env-btn-${e()}`}
                        label={e()}
                        active={envFilter().trim() === e()}
                        onPress={() => {
                          envFilter.set(e());
                          loadTabData({ autoWiden: false, refreshOpenDetail: true });
                        }}
                      />
                    )}
                  </Each>
                </SegTrack>
              </View>
            </If>

            <If when={latestDeploy() !== null}>
              <Button
                testID="header-release-chip"
                onPress={() => {
                  currentTab.set("releases");
                  loadTabData();
                }}
                class="cursor-pointer"
                hoverStyle={{ borderColor: PALETTE.accent }}
                style={{
                  backgroundColor: PALETTE.surface2,
                  borderColor: PALETTE.border,
                  borderWidth: 1,
                  borderRadius: 999,
                  paddingHorizontal: 9,
                  paddingVertical: 3,
                }}
              >
                <Text style={{ color: PALETTE.text, fontSize: 11, fontWeight: "600" }}>
                  {`Release · ${latestDeploy()!.release}`}
                </Text>
              </Button>
            </If>

            <If when={queueHealth() !== null && (!queueHealth()!.worker_alive || !queueHealth()!.apm_alive)}>
              <Badge label="Worker Degraded" tone="err" />
            </If>
            <If
              when={
                queueHealth() !== null &&
                queueHealth()!.worker_alive &&
                queueHealth()!.apm_alive &&
                (queueHealth()!.indexing_errors_since_start > 0 || queueHealth()!.pending_events > 50)
              }
            >
              <Badge label={`Queue Backlog (${queueHealth()!.pending_events})`} tone="warn" />
            </If>
          </View>

          <View style={{ flexDirection: "row", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
            <View style={{ flexDirection: "row", alignItems: "center", gap: 4 }}>
              <Input
                testID="header-trace-jump-input"
                value={quickJumpQuery()}
                onChange={({ value }) => quickJumpQuery.set(value)}
                onSubmit={() => handleQuickTraceJump(quickJumpQuery())}
                placeholder="Jump to trace / event ID..."
                style={{
                  width: 170,
                  fontSize: 11,
                  paddingHorizontal: 8,
                  paddingVertical: 4,
                  borderRadius: 6,
                  borderWidth: 1,
                  borderColor: PALETTE.border,
                  backgroundColor: PALETTE.bg,
                  color: PALETTE.text,
                }}
              />
              <If when={quickJumpQuery().trim().length > 0}>
                <ActionBtn
                  testID="header-trace-jump-btn"
                  label="Go"
                  small
                  primary
                  onPress={() => handleQuickTraceJump(quickJumpQuery())}
                />
              </If>
            </View>

            <SegTrack>
              <Each of={windowChoices} key={(w) => w[0]}>
                {(w) => (
                  <SegBtn
                    testID={`window-btn-${w()[0]}`}
                    label={w()[1]}
                    active={windowMins() === w()[0]}
                    onPress={() => {
                      infoMsg.set("");
                      windowMins.set(w()[0]);
                      loadTabData({ autoWiden: false, refreshOpenDetail: true });
                    }}
                  />
                )}
              </Each>
            </SegTrack>

            <ActionBtn
              testID="auto-refresh-btn"
              label={autoRefreshSec() > 0 ? `Live ${autoRefreshSec()}s` : "Live: Off"}
              small
              active={autoRefreshSec() > 0}
              onPress={cycleAutoRefresh}
            />

            <ActionBtn
              testID="refresh-btn"
              label={loading() ? "Syncing..." : `↻ ${formatSyncTime(lastSyncedAt())}`}
              small
              primary={loading()}
              onPress={() => loadTabData({ autoWiden: false, refreshOpenDetail: true })}
            />

            <If
              when={!proxyCfg.proxyAuth}
              else={<Badge label={proxyCfg.allowWrites ? "Host Auth" : "Host Auth · Read-Only"} tone="ok" />}
            >
              <Button
                testID="connect-btn"
                onPress={() => {
                  draftUrl.set(serverUrl());
                  draftToken.set(apiToken());
                  authOpen.set(true);
                }}
                class="cursor-pointer"
                hoverStyle={{ borderColor: PALETTE.accent }}
                style={{
                  flexDirection: "row",
                  alignItems: "center",
                  gap: 6,
                  backgroundColor: PALETTE.surface2,
                  borderColor: PALETTE.border,
                  borderWidth: 1,
                  borderRadius: 6,
                  paddingHorizontal: 9,
                  paddingVertical: 4,
                }}
              >
                <View style={{ width: 6, height: 6, borderRadius: 999, backgroundColor: pipelineDotColor() }} />
                <Text style={{ color: PALETTE.text, fontSize: 11, fontWeight: "600" }}>{shortServerHost()}</Text>
              </Button>
            </If>
          </View>
        </View>

        {/* Row 2: Primary Navigation with Live Counts (Left) + Actionable Triage & Traffic Filter (Right) */}
        <View
          testID="header-row-2"
          style={{
            flexDirection: "row",
            alignItems: "center",
            justifyContent: "space-between",
            flexWrap: "wrap",
            gap: 8,
            paddingTop: 6,
            borderTopColor: PALETTE.border,
            borderTopWidth: 1,
          }}
        >
          <View style={{ flexDirection: "row", gap: 6, flexWrap: "wrap", alignItems: "center" }}>
            <Each of={navTabs} key={(t) => t[0]}>
              {(t) => (
                <ActionBtn
                  testID={`nav-${t()[0]}`}
                  label={tabLabel(t()[0], t()[1])}
                  small
                  active={currentTab() === t()[0]}
                  onPress={() => {
                    currentTab.set(t()[0]);
                    loadTabData();
                  }}
                />
              )}
            </Each>
          </View>

          <View style={{ flexDirection: "row", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
            <If when={unresolvedCounts().errors > 0}>
              <Button
                testID="header-chip-errors"
                onPress={() => {
                  batch(() => {
                    issueCategory.set("error");
                    issueStatus.set("unresolved");
                    currentTab.set("issues");
                  });
                  loadTabData();
                }}
                class="cursor-pointer"
                hoverStyle={{ borderColor: PALETTE.danger }}
                style={{
                  backgroundColor: "rgba(255,92,119,0.16)",
                  borderColor: PALETTE.danger,
                  borderWidth: 1,
                  borderRadius: 999,
                  paddingHorizontal: 9,
                  paddingVertical: 3,
                }}
              >
                <Text style={{ color: PALETTE.danger, fontSize: 11, fontWeight: "700" }}>
                  {`${unresolvedCounts().errors} Errors`}
                </Text>
              </Button>
            </If>

            <If when={unresolvedCounts().perf > 0}>
              <Button
                testID="header-chip-perf"
                onPress={() => {
                  batch(() => {
                    issueCategory.set("performance");
                    issueStatus.set("unresolved");
                    currentTab.set("issues");
                  });
                  loadTabData();
                }}
                class="cursor-pointer"
                hoverStyle={{ borderColor: PALETTE.warn }}
                style={{
                  backgroundColor: "rgba(255,176,32,0.16)",
                  borderColor: PALETTE.warn,
                  borderWidth: 1,
                  borderRadius: 999,
                  paddingHorizontal: 9,
                  paddingVertical: 3,
                }}
              >
                <Text style={{ color: PALETTE.warn, fontSize: 11, fontWeight: "700" }}>
                  {`${unresolvedCounts().perf} Perf`}
                </Text>
              </Button>
            </If>

            <If when={currentTab() === "endpoints"}>
              <View style={{ flexDirection: "row", alignItems: "center", gap: 6 }}>
                <If when={unresolvedCounts().errors > 0 || unresolvedCounts().perf > 0}>
                  <HeaderDivider />
                </If>
                <Text style={{ color: PALETTE.muted, fontSize: 11 }}>Traffic</Text>
                <SegTrack>
                  <Each of={opChoices} key={(o) => o[0]}>
                    {(o) => (
                      <SegBtn
                        testID={`op-btn-${o()[0]}`}
                        label={o()[1]}
                        active={opClass() === o()[0]}
                        onPress={() => {
                          opClass.set(o()[0]);
                          loadTabData();
                        }}
                      />
                    )}
                  </Each>
                </SegTrack>
              </View>
            </If>
          </View>
        </View>

        <If when={Boolean(infoMsg())}>
          <Text style={{ color: PALETTE.accent, fontSize: 12 }}>{infoMsg()}</Text>
        </If>
        <If when={Boolean(statusMsg())}>
          <Text style={{ color: PALETTE.danger, fontSize: 12 }}>{statusMsg()}</Text>
        </If>
      </View>

      <View style={{ flex: 1 }}>
        <If when={currentTab() === "endpoints"}>
          <View style={{ flex: 1 }}>
            {/* Pre-reserved flush Master-Detail Split (>=1080px) with Drill-Down fallback (<1080px) */}
            <If
              when={isWideViewport()}
              else={
                  <If
                    when={hasDetailOpen()}
                    else={
                      <Scroll style={{ flex: 1 }}>
                        <View style={{ padding: 18 }}>
                          <EndpointsTable
                            items={endpoints}
                            projectLabel={activeProjectLabel}
                            windowLabel={activeWindowLabel}
                            selectedTx={selectedTx}
                            denseTable={() => true}
                            filterQuery={endpointFilter}
                            onFilterChange={(q) => endpointFilter.set(q)}
                            onWidenWindow={() => {
                              windowMins.set(43200);
                              infoMsg.set("");
                              loadTabData({ autoWiden: false });
                            }}
                            onSelectEndpoint={(tx) => openEndpointDetail(tx)}
                          />
                        </View>
                      </Scroll>
                    }
                  >
                    <View style={{ flex: 1 }}>
                      <View
                        style={{
                          flexDirection: "row",
                          alignItems: "center",
                          justifyContent: "space-between",
                          paddingHorizontal: 18,
                          paddingVertical: 10,
                          backgroundColor: PALETTE.surface2,
                          borderBottomColor: PALETTE.border,
                          borderBottomWidth: 1,
                          gap: 8,
                          flexWrap: "wrap",
                        }}
                      >
                        <View style={{ flexDirection: "row", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
                          <ActionBtn
                            label={`← All Endpoints (${endpoints().length})`}
                            small
                            onPress={closeAllDetail}
                            testID="split-narrow-back"
                          />
                          <Text style={{ color: PALETTE.text, fontSize: 13, fontWeight: "700" }}>
                            {traceDetail() ? traceDetail()!.transaction : (selectedTx() ?? endpointDetail()?.transaction ?? "")}
                          </Text>
                        </View>
                        <ActionBtn label="Close Detail" small onPress={closeAllDetail} />
                      </View>
                      <Scroll ref={(el) => { detailScrollRef = el; }} style={{ flex: 1 }}>
                        <View style={{ padding: 18 }}>{renderActiveDetailContent()}</View>
                      </Scroll>
                    </View>
                  </If>
                }
              >
                <ResizablePanelGroup
                  axis="horizontal"
                  style={{ flex: 1 }}
                  handleStyle={{ backgroundColor: PALETTE.border, width: 2 }}
                  handleThumbStyle={{ backgroundColor: PALETTE.muted, width: 2, height: 28, borderRadius: 999 }}
                >
                  <ResizablePanel size={370} minSize={300} maxSize={540} fixed>
                    <EndpointsRail
                      items={endpoints}
                      projectLabel={activeProjectLabel}
                      windowLabel={activeWindowLabel}
                      selectedTx={selectedTx}
                      sortBy={endpointSort}
                      onChangeSort={(s) => endpointSort.set(s)}
                      filterQuery={endpointFilter}
                      onFilterChange={(q) => endpointFilter.set(q)}
                      onWidenWindow={() => {
                        windowMins.set(43200);
                        infoMsg.set("");
                        loadTabData({ autoWiden: false });
                      }}
                      onSelectEndpoint={(tx) => openEndpointDetail(tx)}
                    />
                  </ResizablePanel>
                  <ResizablePanel minSize={520}>
                    <If
                      when={hasDetailOpen()}
                      else={
                        <WindowOverviewPanel
                          items={endpoints}
                          projectLabel={activeProjectLabel}
                          windowLabel={activeWindowLabel}
                          onSelectEndpoint={(tx) => openEndpointDetail(tx)}
                          onWidenWindow={() => {
                            windowMins.set(43200);
                            infoMsg.set("");
                            loadTabData({ autoWiden: false });
                          }}
                        />
                      }
                    >
                      <If
                        when={traceDetail() !== null}
                        else={
                          <EndpointDetailStudio
                            detail={endpointDetail}
                            loading={detailLoading}
                            selectedTx={selectedTx}
                            pinned={() => true}
                            closeLabel={() => "Overview"}
                            scrollRef={(el) => { detailScrollRef = el; }}
                            latencyRange={aggRange}
                            expandedNodeId={aggNodeId}
                            selectedTraceNode={traceNodeDetail}
                            sectionTab={detailSectionTab}
                            onChangeSectionTab={(t) => {
                              detailSectionTab.set(t);
                              resetDetailScroll();
                            }}
                            onChangeAggregateSlice={(range, nodeId) => {
                              const tx = endpointDetail()?.transaction;
                              if (tx) {
                                openEndpointDetail(tx, {
                                  range,
                                  nodeId,
                                  pinnedUntil: aggPinnedUntil(),
                                });
                              }
                            }}
                            onInspectTraceNode={(nodeId) => openTraceNodeDetail(nodeId)}
                            onClose={closeAllDetail}
                            onSelectTrace={(ev) => openTraceDetail(ev)}
                          />
                        }
                      >
                        <Scroll ref={(el) => { detailScrollRef = el; }} style={{ flex: 1 }}>
                          <View style={{ padding: 18 }}>
                            <TraceStudio
                              trace={traceDetail}
                              backLabel={() =>
                                endpointDetail()?.transaction ? `← Back to ${endpointDetail()!.transaction}` : "← Back"
                              }
                              onBackToEndpoint={
                                endpointDetail() !== null
                                  ? () => {
                                      traceDetail.set(null);
                                      resetDetailScroll();
                                    }
                                  : undefined
                              }
                              onClose={() => {
                                traceDetail.set(null);
                                resetDetailScroll();
                              }}
                            />
                          </View>
                        </Scroll>
                      </If>
                    </If>
                  </ResizablePanel>
                </ResizablePanelGroup>
              </If>
          </View>
        </If>

        <If when={currentTab() !== "endpoints"}>
          <Scroll style={{ flex: 1 }}>
            <View style={{ padding: 18, gap: 16 }}>

          <If when={currentTab() === "n1"}>
            <Card>
              <Text style={{ color: PALETTE.text, fontSize: 15, fontWeight: "700" }}>
                Top N+1 SQL Offenders &amp; Call Stacks
              </Text>
              <If
                when={n1Items().length > 0}
                else={<Text style={{ color: PALETTE.muted, fontSize: 12 }}>No N+1 queries detected in this window.</Text>}
              >
                <View style={{ gap: 8 }}>
                  <Each of={n1Items()} key={(s) => `${s.transaction ?? ""}:${s.sql_fingerprint}`}>
                    {(item) => {
                      const s = () => item();
                      return (
                        <View
                          style={{
                            padding: 12,
                            borderRadius: 8,
                            backgroundColor: PALETTE.surface2,
                            borderColor: PALETTE.border,
                            borderWidth: 1,
                            gap: 5,
                          }}
                        >
                          <View style={{ flexDirection: "row", justifyContent: "space-between", flexWrap: "wrap", gap: 6 }}>
                            <View style={{ flexDirection: "row", alignItems: "center", gap: 6 }}>
                              <Badge label={`${s().avg_calls_per_tx}x / req`} tone="warn" />
                              <Text style={{ color: PALETTE.text, fontSize: 13, fontWeight: "700" }}>{s().transaction ?? ""}</Text>
                            </View>
                            <Text style={{ color: PALETTE.muted, fontSize: 12 }}>{`${s().n_plus_one_tx_count} N+1 reqs · ${s().total_ms} ms`}</Text>
                          </View>
                          <Text style={{ color: "#dbeafe", fontSize: 12 }}>{s().sample_sql}</Text>
                          <If when={(s().call_stack?.length ?? 0) > 0}>
                            <View style={{ gap: 2, paddingTop: 4 }}>
                              <Each of={s().call_stack} key={(fr) => fr}>
                                {(fr) => (
                                  <Text style={{ color: isInAppFrameLine(fr()) ? "#f8fafc" : PALETTE.muted, fontSize: 11 }}>
                                    {`-> ${fr()}`}
                                  </Text>
                                )}
                              </Each>
                            </View>
                          </If>
                        </View>
                      );
                    }}
                  </Each>
                </View>
              </If>
            </Card>
          </If>

          <If when={currentTab() === "issues"}>
            <Card>
              <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
                <Text style={{ color: PALETTE.text, fontSize: 15, fontWeight: "700" }}>Unified Error &amp; Performance Issues</Text>
                <View style={{ flexDirection: "row", gap: 6, flexWrap: "wrap" }}>
                  <ActionBtn label="All" small active={issueCategory() === ""} onPress={() => { issueCategory.set(""); loadTabData(); }} />
                  <ActionBtn label="Error" small active={issueCategory() === "error"} onPress={() => { issueCategory.set("error"); loadTabData(); }} />
                  <ActionBtn label="Perf" small active={issueCategory() === "performance"} onPress={() => { issueCategory.set("performance"); loadTabData(); }} />
                  <ActionBtn label="Unresolved" small active={issueStatus() === "unresolved"} onPress={() => { issueStatus.set("unresolved"); loadTabData(); }} />
                  <ActionBtn label="Resolved" small active={issueStatus() === "resolved"} onPress={() => { issueStatus.set("resolved"); loadTabData(); }} />
                </View>
              </View>
              <View style={{ gap: 6 }}>
                <Each of={issues()} key={(i) => i.id}>
                  {(iss) => {
                    const i = () => iss();
                    return (
                      <View
                        style={{
                          padding: 10,
                          borderRadius: 8,
                          backgroundColor: PALETTE.surface2,
                          borderColor: PALETTE.border,
                          borderWidth: 1,
                          flexDirection: "row",
                          justifyContent: "space-between",
                          alignItems: "center",
                          flexWrap: "wrap",
                          gap: 8,
                        }}
                      >
                        <View style={{ flex: 1, minWidth: 220, gap: 4 }}>
                          <View style={{ flexDirection: "row", gap: 6, alignItems: "center", flexWrap: "wrap" }}>
                            <Badge label={i().category} tone={i().category === "performance" ? "warn" : "err"} />
                            <Badge label={i().status} tone={i().status === "resolved" ? "ok" : "muted"} />
                            <Badge label={i().platform} tone="accent" />
                            <Text style={{ color: PALETTE.text, fontSize: 13, fontWeight: "700" }}>{i().title}</Text>
                          </View>
                          <Text style={{ color: PALETTE.muted, fontSize: 11 }}>{`x${i().count} · ${i().culprit ?? "-"}`}</Text>
                        </View>
                        <If when={proxyCfg.allowWrites}>
                          <View style={{ flexDirection: "row", gap: 6 }}>
                            <If when={i().status !== "resolved"}>
                              <ActionBtn label="Resolve" small onPress={() => updateIssue(i().id, "resolved")} />
                            </If>
                            <If when={i().status !== "unresolved"}>
                              <ActionBtn label="Reopen" small onPress={() => updateIssue(i().id, "unresolved")} />
                            </If>
                          </View>
                        </If>
                      </View>
                    );
                  }}
                </Each>
              </View>
            </Card>
          </If>

          <If when={currentTab() === "logs"}>
            <Card>
              <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center", flexWrap: "wrap", gap: 8 }}>
                <Text style={{ color: PALETTE.text, fontSize: 15, fontWeight: "700" }}>Structured Logs &amp; Pattern Clusters</Text>
                <View style={{ flexDirection: "row", gap: 6, flexWrap: "wrap", alignItems: "center" }}>
                  <ActionBtn label="Stream" small active={logsMode() === "stream"} onPress={() => { logsMode.set("stream"); loadTabData(); }} />
                  <ActionBtn label="Patterns" small active={logsMode() === "patterns"} onPress={() => { logsMode.set("patterns"); loadTabData(); }} />
                  <ActionBtn label="All" small active={logsLevel() === ""} onPress={() => { logsLevel.set(""); loadTabData(); }} />
                  <ActionBtn label="warn+" small active={logsLevel() === "warn+"} onPress={() => { logsLevel.set("warn+"); loadTabData(); }} />
                  <ActionBtn label="error+" small active={logsLevel() === "error+"} onPress={() => { logsLevel.set("error+"); loadTabData(); }} />
                </View>
              </View>
              <If when={logsMode() === "patterns"} else={
                <View style={{ gap: 5 }}>
                  <Each of={logRows()} key={(l) => l.id}>
                    {(lAcc) => {
                      const l = () => lAcc();
                      return (
                        <View
                          class="cursor-pointer"
                          hoverStyle={{ borderColor: PALETTE.accent }}
                          onPress={() => {
                            if (l().trace_id) {
                              currentTab.set("endpoints");
                              openTraceDetail(l().trace_id!);
                            }
                          }}
                          style={{ padding: 9, borderRadius: 6, backgroundColor: PALETTE.surface2, borderColor: "transparent", borderWidth: 1, gap: 3 }}
                        >
                          <View style={{ flexDirection: "row", gap: 6, alignItems: "center" }}>
                            <Badge label={l().level} tone={l().level === "error" || l().level === "fatal" ? "err" : l().level === "warn" ? "warn" : "accent"} />
                            <Text style={{ color: PALETTE.muted, fontSize: 11 }}>{l().service}</Text>
                            <If when={Boolean(l().trace_id)}>
                              <Text style={{ color: PALETTE.accent, fontSize: 11 }}>{`trace=${l().trace_id!.slice(0, 12)}`}</Text>
                            </If>
                          </View>
                          <Text style={{ color: PALETTE.text, fontSize: 12 }}>{l().body}</Text>
                        </View>
                      );
                    }}
                  </Each>
                </View>
              }>
                <View style={{ gap: 5 }}>
                  <Each of={logPatterns()} key={(p) => `${p.level}:${p.service}:${p.pattern_fingerprint}`}>
                    {(pAcc) => {
                      const p = () => pAcc();
                      return (
                        <View style={{ padding: 9, borderRadius: 6, backgroundColor: PALETTE.surface2, gap: 3 }}>
                          <View style={{ flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
                            <View style={{ flexDirection: "row", gap: 6, alignItems: "center" }}>
                              <Badge label={p().level} tone={p().level === "error" || p().level === "fatal" ? "err" : p().level === "warn" ? "warn" : "accent"} />
                              <Text style={{ color: PALETTE.muted, fontSize: 11 }}>{p().service}</Text>
                            </View>
                            <Text style={{ color: PALETTE.text, fontSize: 12, fontWeight: "700" }}>{`${p().count} hits`}</Text>
                          </View>
                          <Text style={{ color: PALETTE.text, fontSize: 12 }}>{p().pattern_template}</Text>
                        </View>
                      );
                    }}
                  </Each>
                </View>
              </If>
            </Card>
          </If>

          <If when={currentTab() === "releases"}>
            <View style={{ gap: 14 }}>
              <Card>
                <Text style={{ color: PALETTE.text, fontSize: 15, fontWeight: "700" }}>
                  Detected Deploys &amp; Release Traffic
                </Text>
                <If
                  when={deploys().length > 0}
                  else={<Text style={{ color: PALETTE.muted, fontSize: 12 }}>No deploy activity recorded in the last 30d.</Text>}
                >
                  <View style={{ gap: 6 }}>
                    <Each of={deploys()} key={(d) => `${d.release}:${d.environment}`}>
                      {(dAcc) => {
                        const d = () => dAcc();
                        const errPct = `${(d().error_rate * 100).toFixed(2)}%`;
                        return (
                          <View
                            testID={`deploy-row-${d().release}`}
                            style={{
                              padding: 10,
                              borderRadius: 8,
                              backgroundColor: PALETTE.surface2,
                              flexDirection: "row",
                              justifyContent: "space-between",
                              alignItems: "center",
                              flexWrap: "wrap",
                              gap: 8,
                            }}
                          >
                            <View style={{ gap: 2 }}>
                              <Text style={{ color: PALETTE.text, fontSize: 13, fontWeight: "700" }}>{d().release}</Text>
                              <Text style={{ color: PALETTE.muted, fontSize: 11 }}>
                                {`${d().environment} · ${d().tx_count} txs · ${d().error_count} errors`}
                              </Text>
                            </View>
                            <Badge
                              label={`${errPct} error rate`}
                              tone={d().error_rate >= 0.05 ? "err" : d().error_rate > 0 ? "warn" : "ok"}
                            />
                          </View>
                        );
                      }}
                    </Each>
                  </View>
                </If>
              </Card>

              <Card>
                <Text style={{ color: PALETTE.text, fontSize: 15, fontWeight: "700" }}>Release Health (Sessions)</Text>
                <If
                  when={releases().length > 0}
                  else={<Text style={{ color: PALETTE.muted, fontSize: 12 }}>No client session telemetry in this window.</Text>}
                >
                  <View style={{ gap: 6 }}>
                    <Each of={releases()} key={(r) => `${r.release}:${r.environment}`}>
                      {(rAcc) => {
                        const r = () => rAcc();
                        return (
                          <View style={{ padding: 10, borderRadius: 8, backgroundColor: PALETTE.surface2, flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
                            <View>
                              <Text style={{ color: PALETTE.text, fontSize: 13, fontWeight: "700" }}>{r().release}</Text>
                              <Text style={{ color: PALETTE.muted, fontSize: 11 }}>{`${r().environment} · ${r().total_sessions} sessions (${r().crashed_sessions} crashed)`}</Text>
                            </View>
                            <Badge label={`${(r().crash_free_rate * 100).toFixed(2)}% crash-free`} tone={r().crash_free_rate >= 0.99 ? "ok" : "err"} />
                          </View>
                        );
                      }}
                    </Each>
                  </View>
                </If>
              </Card>
            </View>
          </If>

          <If when={currentTab() === "monitors"}>
            <Card>
              <Text style={{ color: PALETTE.text, fontSize: 15, fontWeight: "700" }}>Cron Monitors</Text>
              <View style={{ gap: 6 }}>
                <Each of={monitors()} key={(m) => `${m.monitor_slug}:${m.environment}`}>
                  {(mAcc) => {
                    const m = () => mAcc();
                    return (
                      <View style={{ padding: 10, borderRadius: 8, backgroundColor: PALETTE.surface2, flexDirection: "row", justifyContent: "space-between", alignItems: "center" }}>
                        <View>
                          <Text style={{ color: PALETTE.text, fontSize: 13, fontWeight: "700" }}>{m().monitor_slug}</Text>
                          <Text style={{ color: PALETTE.muted, fontSize: 11 }}>{`${m().environment} · ${m().schedule_value ?? m().schedule_type ?? "-"} · OK ${m().ok_count} / Err ${m().error_count}`}</Text>
                        </View>
                        <Badge label={m().last_status} tone={m().last_status === "ok" ? "ok" : m().last_status === "in_progress" ? "warn" : "err"} />
                      </View>
                    );
                  }}
                </Each>
              </View>
            </Card>
          </If>
            </View>
          </Scroll>
        </If>
      </View>

      <Dialog
        open={authOpen()}
        onOpenChange={({ open }) => authOpen.set(open)}
        accessibilityLabel="Connect Oxiscope Server"
      >
        <View
          style={{
            width: 440,
            maxWidth: "92%",
            backgroundColor: PALETTE.surface,
            borderColor: PALETTE.border,
            borderWidth: 1,
            borderRadius: 12,
            padding: 18,
            gap: 12,
          }}
        >
          <Text style={{ color: PALETTE.text, fontSize: 16, fontWeight: "700" }}>Connect to Oxiscope Server</Text>
          <Text style={{ color: PALETTE.muted, fontSize: 12 }}>
            Run `oxiscope config` on your host and paste the server URL &amp; api_token. Stored locally via NSH Storage.
          </Text>
          <View style={{ gap: 4 }}>
            <Text style={{ color: PALETTE.muted, fontSize: 11 }}>Server URL</Text>
            <Input
              testID="connect-url-input"
              value={draftUrl()}
              onChange={({ value }) => draftUrl.set(value)}
              placeholder="http://127.0.0.1:8080"
              style={{
                padding: 9,
                borderRadius: 6,
                borderWidth: 1,
                borderColor: PALETTE.border,
                backgroundColor: PALETTE.surface2,
                color: PALETTE.text,
                fontSize: 13,
              }}
            />
          </View>
          <View style={{ gap: 4 }}>
            <Text style={{ color: PALETTE.muted, fontSize: 11 }}>API Read Token</Text>
            <Input
              testID="connect-token-input"
              value={draftToken()}
              masked={true}
              onChange={({ value }) => draftToken.set(value)}
              placeholder="Paste api_token..."
              style={{
                padding: 9,
                borderRadius: 6,
                borderWidth: 1,
                borderColor: PALETTE.border,
                backgroundColor: PALETTE.surface2,
                color: PALETTE.text,
                fontSize: 13,
              }}
            />
          </View>
          <If when={Boolean(authErr())}>
            <Text style={{ color: PALETTE.danger, fontSize: 12 }}>{authErr()}</Text>
          </If>
          <View style={{ flexDirection: "row", justifyContent: "flex-end", gap: 8 }}>
            <ActionBtn label="Cancel" onPress={() => authOpen.set(false)} />
            <ActionBtn label="Connect & Load" primary onPress={() => applyConnection()} testID="connect-submit-btn" />
          </View>
        </View>
      </Dialog>
    </View>
  );
}

mount(() => (
  <Window id="main" title="Oxiscope" defaultSize={{ width: 1280, height: 860 }}>
    <App />
  </Window>
));
