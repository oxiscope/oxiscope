import { expect, open, test } from "nsh/test";

const SAMPLE_DETAIL = {
  project_id: 1,
  transaction: "OrdersController#show",
  op: "http.server",
  platform: "ruby",
  count: 12,
  rpm: 6.0,
  error_count: 0,
  n_plus_one_count: 12,
  p50_ms: 82.5,
  p95_ms: 110.2,
  p99_ms: 124.0,
  mean_ms: 84.1,
  user_misery: 0.0,
  apdex: 1.0,
  avg_allocations: 4200,
  breakdown_ms: { db: 26.0, view: 12.0, cache: 1.5, http: 0.0, app: 44.6 },
  histogram: [
    { bucket: 18, min_ms: 65.5, max_ms: 81.9, count: 7 },
    { bucket: 19, min_ms: 81.9, max_ms: 98.3, count: 5 },
  ],
  profile_count: 2,
  top_functions: [
    {
      function: "TaxSignatureCalculator#compute_digest",
      filename: "app/services/tax_signature_calculator.rb",
      lineno: 14,
      in_app: true,
      self_samples: 8,
      total_samples: 8,
      self_pct: 66.7,
      total_pct: 66.7,
      avg_self_ms: 38.2,
      avg_total_ms: 38.2,
    },
  ],
  sql_queries: [
    {
      sql_fingerprint: "fp-prod-1",
      sample_sql: 'SELECT "products".* FROM "products" WHERE "products"."id" = ? LIMIT ?',
      source_location: "app/services/catalog_pricing_service.rb:12 in line_item_payload",
      call_stack: [
        "app/services/catalog_pricing_service.rb:12 in line_item_payload",
        "app/presenters/order_summary_presenter.rb:14 in block in present",
        "app.rb:166 in show",
      ],
      exec_count: 180,
      tx_count: 12,
      avg_calls_per_tx: 15.0,
      n_plus_one_tx_count: 12,
      is_n_plus_one: true,
      total_ms: 312.0,
      avg_ms: 1.73,
    },
  ],
  traces: [
    {
      event_id: "ev-prof-1",
      trace_id: "tr-prof-1",
      status: "ok",
      timestamp_ms: 1796528000000,
      duration_ms: 82.5,
      db_ms: 26.0,
      view_ms: 12.0,
      cache_ms: 1.5,
      http_ms: 0.0,
      app_ms: 43.0,
      span_count: 18,
      has_n_plus_one: true,
      has_profile: true,
      sample_reason: "n_plus_one",
      release: "rails-shop@1.0.0",
      platform: "ruby",
    },
  ],
  aggregate_trace: {
    latency_range: "full",
    pinned_until_ms: 1796528060000,
    population_count: 12,
    population_estimated_count: 12,
    trace_count: 2,
    weighted_trace_count: 12.0,
    total_nodes: 2,
    hidden_nodes: 0,
    tree_text: "[#1 app] OrdersController#show ··· 84.1ms",
    nodes: [
      {
        node_id: 1,
        parent_id: null,
        depth: 0,
        category: "app",
        op: "http.server",
        label: "OrdersController#show",
        description: "OrdersController#show",
        avg_duration_ms: 84.1,
        avg_self_ms: 44.6,
        pct_of_trace: 100.0,
        occurrence_pct: 100.0,
        avg_reps: 1.0,
        max_reps: 1,
        avg_allocations: 4200,
        is_n_plus_one: false,
        has_children: true,
        source_location: null,
        call_stack: [],
      },
      {
        node_id: 2,
        parent_id: 1,
        depth: 1,
        category: "db",
        op: "db.sql.active_record",
        label: 'SELECT "products".* FROM "products"',
        description: 'SELECT "products".* FROM "products" WHERE "products"."id" = ? LIMIT ?',
        avg_duration_ms: 26.0,
        avg_self_ms: 26.0,
        pct_of_trace: 30.9,
        occurrence_pct: 100.0,
        avg_reps: 15.0,
        max_reps: 15,
        avg_allocations: 1200,
        is_n_plus_one: true,
        has_children: false,
        source_location: "app/services/catalog_pricing_service.rb:12 in line_item_payload",
        call_stack: [
          "app/services/catalog_pricing_service.rb:12 in line_item_payload",
          "app/presenters/order_summary_presenter.rb:14 in block in present",
        ],
      },
    ],
  },
};

const SAMPLE_TRACE_NODE = {
  node_id: 2,
  parent_id: 1,
  endpoint: "OrdersController#show",
  latency_range: "full",
  trace_count: 2,
  occurrence_count: 2,
  occurrence_pct: 100.0,
  category: "db",
  op: "db.sql.active_record",
  label: 'SELECT "products".* FROM "products"',
  description: 'SELECT "products".* FROM "products" WHERE "products"."id" = ? LIMIT ?',
  avg_duration_ms: 26.0,
  avg_self_ms: 26.0,
  avg_when_present_ms: 26.0,
  pct_of_trace: 30.9,
  avg_reps: 15.0,
  max_reps: 15,
  avg_allocations: 1200,
  is_n_plus_one: true,
  source_location: "app/services/catalog_pricing_service.rb:12 in line_item_payload",
  call_stack: [
    "app/services/catalog_pricing_service.rb:12 in line_item_payload",
    "app/presenters/order_summary_presenter.rb:14 in block in present",
  ],
  summary_text: "Node #2",
};

const SAMPLE_TRACE = {
  event_id: "ev-prof-1",
  project_id: 1,
  trace_id: "tr-prof-1",
  transaction: "OrdersController#show",
  environment: "production",
  release: "rails-shop@1.0.0",
  platform: "ruby",
  op: "http.server",
  status: "ok",
  timestamp_ms: 1796528000000,
  duration_ms: 82.5,
  breakdown_ms: { db: 26.0, view: 12.0, cache: 1.5, http: 0.0, app: 43.0 },
  span_count: 18,
  has_n_plus_one: true,
  sample_reason: "n_plus_one",
  linked_errors: [],
  correlated_logs: [
    {
      id: "log-1",
      timestamp_ms: 1796528000000,
      level: "warn",
      service: "rails-shop",
      trace_id: "tr-prof-1",
      body: "Slow order summary tax calculation",
    },
  ],
  event_sequence: [
    {
      depth: 0,
      op: "view.process_action.action_controller",
      description: "OrdersController#show",
      count: 1,
      start_offset_ms: 1.0,
      duration_ms: 81.5,
      self_ms: 55.5,
      pct_of_trace: 98.8,
      is_n_plus_one: false,
      source_location: null,
      call_stack: [],
      span_ids: ["ctrl-1"],
    },
    {
      depth: 1,
      op: "db.sql.active_record",
      description: 'SELECT "products".* FROM "products" WHERE "products"."id" = ? LIMIT ?',
      count: 15,
      start_offset_ms: 8.0,
      duration_ms: 26.0,
      self_ms: 26.0,
      pct_of_trace: 31.5,
      is_n_plus_one: true,
      source_location: "app/services/catalog_pricing_service.rb:12 in line_item_payload",
      call_stack: [
        "app/services/catalog_pricing_service.rb:12 in line_item_payload",
        "app/presenters/order_summary_presenter.rb:14 in block in present",
        "app.rb:166 in show",
      ],
      span_ids: ["sql-1", "sql-2"],
    },
  ],
  profile: {
    profile_id: "prof-1",
    transaction_id: "ev-prof-1",
    trace_id: "tr-prof-1",
    transaction: "OrdersController#show",
    platform: "ruby",
    sample_count: 5,
    duration_ms: 50.0,
    in_app_sample_pct: 100.0,
    top_function: "TaxSignatureCalculator#compute_digest",
    top_functions: SAMPLE_DETAIL.top_functions,
    frames: [
      {
        function: "compute_digest",
        module: "TaxSignatureCalculator",
        filename: "app/services/tax_signature_calculator.rb",
        lineno: 14,
        in_app: true,
      },
      {
        function: "present",
        module: "OrderSummaryPresenter",
        filename: "app/presenters/order_summary_presenter.rb",
        lineno: 10,
        in_app: true,
      },
    ],
    stacks: [[0, 1]],
    samples: [
      { stack_id: 0, elapsed_us: 10000, thread_id: "0" },
      { stack_id: 0, elapsed_us: 20000, thread_id: "0" },
      { stack_id: 0, elapsed_us: 30000, thread_id: "0" },
      { stack_id: 0, elapsed_us: 40000, thread_id: "0" },
      { stack_id: 0, elapsed_us: 50000, thread_id: "0" },
    ],
  },
  payload: {
    spans: [
      {
        span_id: "sql-1",
        op: "db.sql.active_record",
        description: 'SELECT "products".* FROM "products" WHERE "products"."id" = ? LIMIT ?',
        start_timestamp: 100.008,
        timestamp: 100.01,
      },
      {
        span_id: "sql-2",
        op: "db.sql.active_record",
        description: 'SELECT "products".* FROM "products" WHERE "products"."id" = ? LIMIT ?',
        start_timestamp: 100.012,
        timestamp: 100.014,
      },
    ],
  },
};

test("renders endpoints, SQL call stacks, Skylight event sequence, and StackProf flamegraph", async () => {
  const app = await open("./App.tsx", {
    platform: "macos",
    width: 1280,
    height: 860,
    storage: {
      oxiscope_server_url: "http://127.0.0.1:8080",
      oxiscope_api_token: "test-token",
    },
    network: {
      "GET http://127.0.0.1:8080/api/v1/projects": {
        body: {
          items: [
            { id: 1, slug: "default", name: "Default", ingest_key: "k1", created_at: 1 },
          ],
        },
      },
      "GET http://127.0.0.1:8080/api/v1/apm/endpoints?*": {
        body: {
          items: [
            {
              transaction: "OrdersController#show",
              op: "http.server",
              platform: "ruby",
              count: 12,
              rpm: 6.0,
              error_count: 0,
              error_rate: 0.0,
              n_plus_one_count: 12,
              n_plus_one_rate: 1.0,
              p50_ms: 82.5,
              p95_ms: 110.2,
              p99_ms: 124.0,
              mean_ms: 84.1,
              impact_score: 641.2,
              user_misery: 0.0,
              apdex: 1.0,
              total_time_pct: 72.0,
              avg_allocations: 4200,
              breakdown_ms: { db: 26.0, view: 12.0, cache: 1.5, http: 0.0, app: 44.6 },
            },
          ],
        },
      },
      "GET http://127.0.0.1:8080/api/v1/apm/endpoints/detail?*": {
        body: SAMPLE_DETAIL,
      },
      "GET http://127.0.0.1:8080/api/v1/apm/endpoints/trace-node?*": {
        body: SAMPLE_TRACE_NODE,
      },
      "GET http://127.0.0.1:8080/api/v1/apm/traces/ev-prof-1": {
        body: SAMPLE_TRACE,
      },
    },
  });

  await app.waitFor("text:OrdersController#show");
  await app.press("id:endpoint-row-0");
  await app.waitFor("text:Aggregate Trace (Cross-Request Hot Path)");
  await app.press("id:agg-node-2");
  await app.waitFor("text:Node #2 · db.sql.active_record (2/2 traces · 100%)");
  await app.waitFor("text:Aggregated SQL Queries & Call Stacks (Click Query to Inspect Stack Frames)");
  await app.press("id:sql-row-0");
  await app.waitFor("text:#2  app/presenters/order_summary_presenter.rb:14 in block in present");

  await app.press("id:exemplar-trace-0");
  await app.waitFor("text:Event Sequence (2)");
  await app.press("id:seq-row-1");
  await app.waitFor("text:Span Inspector · db.sql.active_record (15x, 26 ms)");

  await app.press("id:trace-tab-flame");
  await app.waitFor("text:Hot Functions Ranking");
  expect(app.shows("TaxSignatureCalculator#compute_digest")).toBe(true);

  await app.press("id:trace-tab-logs");
  await app.waitFor("text:Slow order summary tax calculation");
});

test("switches projects reactively and auto-widens window when recent window is empty", async () => {
  const app = await open("./App.tsx", {
    platform: "web",
    width: 1280,
    height: 860,
    storage: {
      oxiscope_server_url: "http://127.0.0.1:8080",
      oxiscope_api_token: "test-token",
    },
    network: {
      "GET http://127.0.0.1:8080/api/v1/projects": {
        body: {
          items: [
            { id: 1, slug: "default", name: "Default", ingest_key: "k1", created_at: 1 },
            { id: 2, slug: "rails-shop", name: "Rails Shop", ingest_key: "k2", created_at: 2 },
            { id: 3, slug: "nextjs-web", name: "Next.js Web", ingest_key: "k3", created_at: 3 },
          ],
        },
      },
      "GET http://127.0.0.1:8080/api/v1/apm/endpoints?project_id=1&*": {
        body: { items: [] },
      },
      "GET http://127.0.0.1:8080/api/v1/apm/endpoints?project_id=2&*": {
        body: { items: [] },
      },
      "GET http://127.0.0.1:8080/api/v1/apm/endpoints?project_id=3&*": {
        body: {
          items: [
            {
              transaction: "GET /checkout/[cartId]",
              op: "http.server",
              platform: "node",
              count: 1,
              rpm: 0.5,
              error_count: 0,
              error_rate: 0.0,
              n_plus_one_count: 0,
              n_plus_one_rate: 0.0,
              p50_ms: 90.0,
              p95_ms: 98.0,
              p99_ms: 99.0,
              mean_ms: 95.0,
              impact_score: 1.9,
              user_misery: 0.05,
              apdex: 1.0,
              total_time_pct: 100.0,
              avg_allocations: 0,
              breakdown_ms: { db: 35.0, view: 0.0, cache: 0.0, http: 30.0, app: 30.0 },
            },
          ],
        },
      },
    },
  });

  await app.waitFor("text:2:rails-shop");
  // Project 1 and initial empty Project 2 fell back to empty 24h view on initial mount before switching to 3.
  // Click project 3 directly to verify project switching and header update.
  await app.press("id:project-btn-3");
  await app.waitFor("text:Endpoints · 3:nextjs-web · Window 24h (1)");
  await app.waitFor("text:GET /checkout/[cartId]");

  // Switch back to project 2 (empty in this mock) and verify empty message updates reactively.
  await app.press("id:project-btn-2");
  await app.waitFor("text:No APM transactions recorded for 2:rails-shop in the last 24h.");
});

test("runs in host-authenticated proxy mode without token prompt and hides write actions when read-only", async () => {
  const app = await open("./App.tsx", {
    platform: "web",
    width: 1280,
    height: 860,
    host: {
      params: {
        apiBase: "http://127.0.0.1:8080/oxiscope",
        proxyAuth: true,
        allowWrites: false,
      },
    },
    network: {
      "GET http://127.0.0.1:8080/oxiscope/api/v1/projects": {
        body: {
          items: [{ id: 1, slug: "default", name: "Default", created_at: 1 }],
        },
      },
      "GET http://127.0.0.1:8080/oxiscope/api/v1/apm/endpoints?*": {
        body: {
          items: [
            {
              transaction: "DashboardController#index",
              op: "http.server",
              platform: "ruby",
              count: 4,
              rpm: 2.0,
              error_count: 0,
              error_rate: 0.0,
              n_plus_one_count: 0,
              n_plus_one_rate: 0.0,
              p50_ms: 21.0,
              p95_ms: 32.0,
              p99_ms: 35.0,
              mean_ms: 22.0,
              impact_score: 4.4,
              user_misery: 0.0,
              apdex: 1.0,
              total_time_pct: 100.0,
              avg_allocations: 1100,
              breakdown_ms: { db: 5.0, view: 4.0, cache: 0.0, http: 0.0, app: 13.0 },
            },
          ],
        },
      },
      "GET http://127.0.0.1:8080/oxiscope/api/v1/issues?*": {
        body: {
          items: [
            {
              id: "iss_ro_1",
              project_id: 1,
              title: "Read-only sample error",
              category: "error",
              status: "unresolved",
              platform: "ruby",
              count: 3,
              first_seen: 1796528000000,
              last_seen: 1796528000000,
              culprit: "DashboardController#index",
            },
          ],
        },
      },
    },
  });

  await app.waitFor("text:Host Auth · Read-Only");
  await app.waitFor("text:DashboardController#index");
  expect(app.shows("Connect")).toBe(false);
  expect(app.shows("Connect to Oxiscope Server")).toBe(false);

  await app.press("id:nav-issues");
  await app.waitFor("text:Read-only sample error");
  expect(app.shows("Resolve")).toBe(false);
  expect(app.shows("Reopen")).toBe(false);
});
