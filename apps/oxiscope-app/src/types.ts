export interface Project {
  id: number;
  slug: string;
  name: string;
  ingest_key?: string;
  created_at: number;
}

export interface BreakdownMs {
  db: number;
  view: number;
  cache: number;
  http: number;
  app: number;
}

export interface EndpointItem {
  transaction: string;
  op: string;
  platform: string;
  count: number;
  rpm: number;
  error_count: number;
  error_rate: number;
  n_plus_one_count: number;
  n_plus_one_rate: number;
  p50_ms: number;
  p95_ms: number;
  p99_ms: number;
  mean_ms: number;
  impact_score: number;
  user_misery: number;
  apdex: number;
  total_time_pct: number;
  avg_allocations: number;
  breakdown_ms: BreakdownMs;
}

export interface HistogramBucket {
  bucket: number;
  min_ms: number;
  max_ms: number | null;
  count: number;
}

export interface SqlQueryItem {
  sql_fingerprint: string;
  sample_sql: string;
  source_location: string | null;
  call_stack: string[];
  exec_count: number;
  tx_count: number;
  avg_calls_per_tx: number;
  n_plus_one_tx_count: number;
  is_n_plus_one: boolean;
  total_ms: number;
  avg_ms: number;
  transaction?: string;
}

export interface TopFunctionItem {
  function: string;
  module?: string | null;
  filename?: string | null;
  lineno?: number | null;
  in_app: boolean;
  self_samples: number;
  total_samples: number;
  self_pct: number;
  total_pct: number;
  avg_self_ms?: number;
  avg_total_ms?: number;
  self_ms?: number;
  total_ms?: number;
}

export interface TraceSummary {
  event_id: string;
  trace_id: string | null;
  status: string;
  timestamp_ms: number;
  duration_ms: number;
  db_ms: number;
  view_ms: number;
  cache_ms: number;
  http_ms: number;
  app_ms: number;
  span_count: number;
  has_n_plus_one: boolean;
  has_profile: boolean;
  sample_reason: string;
  release: string | null;
  platform: string;
}

export interface AggregateTraceNode {
  node_id: number;
  parent_id: number | null;
  depth: number;
  category: string;
  op: string;
  label: string;
  description: string;
  avg_duration_ms: number;
  avg_self_ms: number;
  pct_of_trace: number;
  occurrence_pct: number;
  avg_reps: number;
  max_reps: number;
  avg_allocations: number;
  is_n_plus_one: boolean;
  has_children: boolean;
  source_location: string | null;
  call_stack: string[];
}

export interface AggregateTracePayload {
  latency_range: string;
  pinned_until_ms: number;
  population_count: number;
  population_estimated_count: number;
  trace_count: number;
  weighted_trace_count: number;
  total_nodes: number;
  hidden_nodes?: number;
  tree_text: string;
  nodes: AggregateTraceNode[];
}

export interface TraceNodeDetail {
  node_id: number;
  parent_id: number | null;
  endpoint: string;
  latency_range: string;
  trace_count: number;
  occurrence_count: number;
  occurrence_pct: number;
  category: string;
  op: string;
  label: string;
  description: string;
  avg_duration_ms: number;
  avg_self_ms: number;
  avg_when_present_ms: number;
  pct_of_trace: number;
  avg_reps: number;
  max_reps: number;
  avg_allocations: number;
  is_n_plus_one: boolean;
  source_location: string | null;
  call_stack: string[];
  summary_text: string;
}

export interface EndpointDetail {
  project_id: number;
  transaction: string;
  op: string;
  platform: string;
  count: number;
  rpm: number;
  error_count: number;
  n_plus_one_count: number;
  p50_ms: number;
  p95_ms: number;
  p99_ms: number;
  mean_ms: number;
  user_misery: number;
  apdex: number;
  avg_allocations: number;
  breakdown_ms: BreakdownMs;
  histogram: HistogramBucket[];
  sql_queries: SqlQueryItem[];
  traces: TraceSummary[];
  profile_count?: number;
  top_functions?: TopFunctionItem[];
  aggregate_trace?: AggregateTracePayload;
}

export interface EventSequenceNode {
  depth: number;
  op: string;
  description: string;
  count: number;
  start_offset_ms: number;
  duration_ms: number;
  self_ms: number;
  pct_of_trace: number;
  is_n_plus_one: boolean;
  source_location: string | null;
  call_stack: string[];
  span_ids: string[];
}

export interface ProfileFrame {
  function: string;
  module?: string;
  filename?: string;
  lineno?: number;
  in_app: boolean;
}

export interface ProfileSample {
  stack_id: number;
  elapsed_us: number;
  thread_id: string;
}

export interface ProfilePayload {
  profile_id: string;
  transaction_id?: string | null;
  trace_id?: string | null;
  transaction: string;
  platform: string;
  sample_count: number;
  duration_ms: number;
  in_app_sample_pct: number;
  top_function?: string | null;
  top_functions: TopFunctionItem[];
  frames: ProfileFrame[];
  stacks: number[][];
  samples: ProfileSample[];
}

export interface RawSpan {
  span_id?: string;
  parent_span_id?: string | null;
  op?: string;
  description?: string;
  start_timestamp?: number;
  timestamp?: number;
  data?: Record<string, unknown>;
}

export interface LinkedError {
  event_id: string;
  issue_id: string;
  title: string;
  received_at: number;
}

export interface LogItem {
  id: string;
  timestamp_ms: number;
  level: string;
  service: string;
  environment?: string;
  trace_id?: string | null;
  body: string;
}

export interface LogPatternItem {
  level: string;
  service: string;
  pattern_fingerprint: string;
  pattern_template: string;
  count: number;
  delta_pct?: number | null;
  is_new?: boolean;
  sample_trace_id?: string | null;
}

export interface TraceDetail {
  event_id: string;
  project_id: number;
  trace_id: string | null;
  transaction: string;
  environment: string;
  release: string | null;
  platform: string;
  op: string;
  status: string;
  timestamp_ms: number;
  duration_ms: number;
  breakdown_ms: BreakdownMs;
  span_count: number;
  has_n_plus_one: boolean;
  sample_reason: string;
  linked_errors: LinkedError[];
  correlated_logs: LogItem[];
  event_sequence: EventSequenceNode[];
  profile?: ProfilePayload | null;
  payload?: {
    start_timestamp?: number;
    timestamp?: number;
    spans?: RawSpan[];
  };
}

export interface IssueItem {
  id: string;
  title: string;
  category: string;
  status: string;
  platform: string;
  culprit: string | null;
  count: number;
  last_seen: number;
  latest_event_id: string;
  regression_count: number;
}

export interface ReleaseItem {
  release: string;
  environment: string;
  total_sessions: number;
  errored_sessions: number;
  crashed_sessions: number;
  abnormal_sessions: number;
  crash_free_rate: number;
}

export interface MonitorItem {
  monitor_slug: string;
  environment: string;
  schedule_type: string | null;
  schedule_value: string | null;
  last_status: string;
  last_checkin_ms: number;
  last_duration_ms: number | null;
  ok_count: number;
  error_count: number;
}

export interface QueueHealth {
  worker_alive: boolean;
  apm_alive: boolean;
  pending_events: number;
  pending_bytes?: number;
  indexed_events?: number;
  indexing_errors_since_start: number;
}

export interface DeployItem {
  release: string;
  environment: string;
  deployed_at_ms: number;
  first_seen_ms: number;
  last_seen_ms: number;
  tx_count: number;
  error_count: number;
  error_rate: number;
  total_sessions: number;
  crash_free_rate: number | null;
  git_sha?: string | null;
  description?: string | null;
  source?: string;
}
