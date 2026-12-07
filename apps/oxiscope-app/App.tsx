import {
  batch,
  mount,
  platform,
  Scroll,
  signal,
  Storage,
  Text,
  UrlScheme,
  View,
} from "nsh";
import { Dialog, Input } from "nsh/base";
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
import { EndpointDetailStudio, EndpointsTable } from "./src/EndpointStudio";
import { TraceStudio } from "./src/TraceStudio";
import type {
  EndpointDetail,
  EndpointItem,
  IssueItem,
  LogItem,
  LogPatternItem,
  MonitorItem,
  Project,
  ReleaseItem,
  SqlQueryItem,
  TraceDetail,
  TraceNodeDetail,
} from "./src/types";
import { ActionBtn, Badge, Card, isInAppFrameLine, PALETTE } from "./src/ui";

type MainTab = "endpoints" | "n1" | "issues" | "logs" | "releases" | "monitors";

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
  const endpointDetail = signal<EndpointDetail | null>(null);
  const aggRange = signal<"full" | "fastest" | "slowest">("full");
  const aggNodeId = signal<number | null>(null);
  const aggPinnedUntil = signal<number | null>(null);
  const traceNodeDetail = signal<TraceNodeDetail | null>(null);
  const traceDetail = signal<TraceDetail | null>(null);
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

  async function loadTabData(opts?: { autoWiden?: boolean; preferNonEmptyProject?: boolean }) {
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
      } else if (tab === "n1") {
        const res = await callApi<{ items: SqlQueryItem[] }>(
          `/api/v1/apm/n-plus-one?project_id=${projectId()}&since_ms=${since}&until_ms=${until}&limit=50${envQs}`,
        );
        n1Items.set(res.items ?? []);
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
        monitors.set(res.items ?? []);
      }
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
      batch(() => {
        aggRange.set(range);
        aggNodeId.set(nodeId);
        aggPinnedUntil.set(detail.aggregate_trace?.pinned_until_ms ?? effectiveUntil);
        traceNodeDetail.set(null);
        endpointDetail.set(detail);
      });
    } catch (err) {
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

  const targetBadge = platform.os === "web" ? "NSH Web" : `NSH Desktop (${platform.os})`;

  return (
    <View style={{ flex: 1, backgroundColor: PALETTE.bg }}>
      <View
        style={{
          backgroundColor: PALETTE.surface,
          borderBottomColor: PALETTE.border,
          borderBottomWidth: 1,
          paddingHorizontal: 18,
          paddingVertical: 12,
          gap: 10,
        }}
      >
        <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", flexWrap: "wrap", gap: 10 }}>
          <View style={{ flexDirection: "row", alignItems: "center", gap: 8, flexWrap: "wrap" }}>
            <Text style={{ color: PALETTE.text, fontSize: 17, fontWeight: "700" }}>Oxiscope Studio</Text>
            <Badge label="Apache-2.0" tone="accent" />
            <Badge label={targetBadge} tone="ok" />
            <Badge label="Skylight + OTel + Sentry" tone="muted" />
          </View>

          <View style={{ flexDirection: "row", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
            <Each of={windowChoices} key={(w) => w[0]}>
              {(w) => (
                <ActionBtn
                  testID={`window-btn-${w()[0]}`}
                  label={w()[1]}
                  small
                  active={windowMins() === w()[0]}
                  onPress={() => {
                    infoMsg.set("");
                    windowMins.set(w()[0]);
                    loadTabData({ autoWiden: false });
                  }}
                />
              )}
            </Each>
            <Each of={opChoices} key={(o) => o[0]}>
              {(o) => (
                <ActionBtn
                  label={o()[1]}
                  small
                  active={opClass() === o()[0]}
                  onPress={() => {
                    opClass.set(o()[0]);
                    loadTabData();
                  }}
                />
              )}
            </Each>
            <ActionBtn
              label={loading() ? "Loading..." : "Refresh"}
              small
              primary
              onPress={() => loadTabData({ autoWiden: false })}
              testID="refresh-btn"
            />
            <If
              when={!proxyCfg.proxyAuth}
              else={<Badge label={proxyCfg.allowWrites ? "Host Auth" : "Host Auth · Read-Only"} tone="ok" />}
            >
              <ActionBtn
                label="Connect"
                small
                onPress={() => {
                  draftUrl.set(serverUrl());
                  draftToken.set(apiToken());
                  authOpen.set(true);
                }}
                testID="connect-btn"
              />
            </If>
          </View>
        </View>

        <View style={{ flexDirection: "row", alignItems: "center", justifyContent: "space-between", flexWrap: "wrap", gap: 8 }}>
          <View style={{ flexDirection: "row", gap: 6, flexWrap: "wrap" }}>
            <Each of={navTabs} key={(t) => t[0]}>
              {(t) => (
                <ActionBtn
                  testID={`nav-${t()[0]}`}
                  label={t()[1]}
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

          <If when={projects().length > 0}>
            <View style={{ flexDirection: "row", alignItems: "center", gap: 6, flexWrap: "wrap" }}>
              <Text style={{ color: PALETTE.muted, fontSize: 11 }}>Project:</Text>
              <Each of={projects()} key={(p) => p.id}>
                {(p) => (
                  <ActionBtn
                    testID={`project-btn-${p().id}`}
                    label={`${p().id}:${p().slug}`}
                    small
                    active={projectId() === p().id}
                    onPress={() => {
                      projectId.set(p().id);
                      endpointDetail.set(null);
                      traceDetail.set(null);
                      infoMsg.set("");
                      loadTabData({ autoWiden: true });
                    }}
                  />
                )}
              </Each>
            </View>
          </If>
        </View>

        <If when={Boolean(infoMsg())}>
          <Text style={{ color: PALETTE.accent, fontSize: 12 }}>{infoMsg()}</Text>
        </If>
        <If when={Boolean(statusMsg())}>
          <Text style={{ color: PALETTE.danger, fontSize: 12 }}>{statusMsg()}</Text>
        </If>
      </View>

      <Scroll style={{ flex: 1 }}>
        <View style={{ padding: 18, gap: 16 }}>
          <If when={currentTab() === "endpoints"}>
            <View style={{ gap: 16 }}>
              <EndpointsTable
                items={endpoints}
                projectLabel={activeProjectLabel}
                windowLabel={activeWindowLabel}
                onWidenWindow={() => {
                  windowMins.set(43200);
                  infoMsg.set("");
                  loadTabData({ autoWiden: false });
                }}
                onSelectEndpoint={(tx) => openEndpointDetail(tx)}
              />
              <EndpointDetailStudio
                detail={endpointDetail}
                latencyRange={aggRange}
                expandedNodeId={aggNodeId}
                selectedTraceNode={traceNodeDetail}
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
                onClose={() => {
                  endpointDetail.set(null);
                  traceNodeDetail.set(null);
                }}
                onSelectTrace={(ev) => openTraceDetail(ev)}
              />
              <TraceStudio trace={traceDetail} onClose={() => traceDetail.set(null)} />
            </View>
          </If>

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
            <Card>
              <Text style={{ color: PALETTE.text, fontSize: 15, fontWeight: "700" }}>Release Health (Sessions)</Text>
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
            </Card>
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
  <Window id="main" title="Oxiscope Studio" defaultSize={{ width: 1280, height: 860 }}>
    <App />
  </Window>
));
