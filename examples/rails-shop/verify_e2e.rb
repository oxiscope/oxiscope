# frozen_string_literal: true

require "json"
require "net/http"
require "socket"
require "tempfile"
require "tmpdir"
require "uri"
require "open3"

ROOT = File.expand_path("../..", __dir__)
OXISCOPE_BIN = ENV["OXISCOPE_BIN"] || begin
  rel = File.join(ROOT, "target/release/oxiscope")
  dbg = File.join(ROOT, "target/debug/oxiscope")
  if File.exist?(dbg) && (!File.exist?(rel) || File.mtime(dbg) >= File.mtime(rel))
    dbg
  else
    rel
  end
end

abort("oxiscope binary not found at #{OXISCOPE_BIN}; build with cargo build -p oxi-server") unless File.exist?(OXISCOPE_BIN)

OXI_BIN = ENV["OXI_BIN"] || begin
  rel = File.join(ROOT, "target/release/oxi")
  dbg = File.join(ROOT, "target/debug/oxi")
  if File.exist?(dbg) && (!File.exist?(rel) || File.mtime(dbg) >= File.mtime(rel))
    dbg
  elsif File.exist?(rel)
    rel
  else
    dbg
  end
end
unless File.exist?(OXI_BIN)
  abort("failed to build oxi binary") unless system("cargo", "build", "--locked", "-p", "oxi-cli", chdir: ROOT)
end

def free_port
  s = TCPServer.new("127.0.0.1", 0)
  port = s.addr[1]
  s.close
  port
end

def http_json(method, url, token: nil, headers: {}, body: nil)
  uri = URI.parse(url)
  http = Net::HTTP.new(uri.host, uri.port)
  req = case method
        when :get then Net::HTTP::Get.new(uri.request_uri)
        when :post then Net::HTTP::Post.new(uri.request_uri)
        when :patch then Net::HTTP::Patch.new(uri.request_uri)
        else raise "unsupported method #{method}"
        end
  req["Authorization"] = "Bearer #{token}" if token
  headers.each { |k, v| req[k] = v }
  if body
    req["Content-Type"] = "application/json"
    req.body = JSON.generate(body)
  end
  res = http.request(req)
  raise "HTTP #{res.code} for #{method} #{url}: #{res.body}" unless res.is_a?(Net::HTTPSuccess)
  JSON.parse(res.body)
end

def find_redis_server
  %w[redis-server /opt/homebrew/bin/redis-server /usr/local/bin/redis-server /usr/bin/redis-server].find do |bin|
    system("command -v #{bin} >/dev/null 2>&1") || File.executable?(bin)
  end
end

Dir.mktmpdir("oxiscope-rails-e2e-") do |tmpdir|
  data_dir = File.join(tmpdir, "oxi-data")
  rails_db = File.join(tmpdir, "rails.sqlite3")
  wire_path = File.join(ROOT, "examples/rails-shop/golden-envelopes.ndjson")
  File.delete(wire_path) if File.exist?(wire_path)

  # Start ephemeral webhook receiver for issue.created & issue.regression notifications.
  webhook_port = free_port
  received_alerts = []
  alert_mutex = Mutex.new
  webhook_server = TCPServer.new("127.0.0.1", webhook_port)
  webhook_running = true
  webhook_thread = Thread.new do
    while webhook_running
      begin
        sock = webhook_server.accept_nonblock
      rescue IO::WaitReadable, Errno::EINTR
        begin
          IO.select([webhook_server], nil, nil, 0.05)
        rescue IOError, Errno::EBADF
          break
        end
        retry if webhook_running
        break
      rescue IOError, StandardError
        break
      end
      Thread.new(sock) do |client|
        headers = {}
        while (line = client.gets) && line != "\r\n"
          k, v = line.split(":", 2)
          headers[k.downcase.strip] = v.strip if k && v
        end
        len = headers["content-length"].to_i
        body = len > 0 ? client.read(len) : ""
        payload = JSON.parse(body) rescue nil
        alert_mutex.synchronize { received_alerts << payload } if payload
        client.write("HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok")
      ensure
        client.close rescue nil
      end
    end
  end

  port = free_port
  base_url = "http://127.0.0.1:#{port}"

  cfg_out, status = Open3.capture2(
    OXISCOPE_BIN, "--data-dir", data_dir, "--port", port.to_s, "--base-url", base_url, "config"
  )
  abort("oxiscope config failed") unless status.success?
  cfg = JSON.parse(cfg_out)
  api_token = cfg.fetch("api_token")

  proj_out, p_status = Open3.capture2(
    OXISCOPE_BIN, "--data-dir", data_dir, "--port", port.to_s, "--base-url", base_url,
    "project-create", "rails-shop", "--name", "Rails Shop"
  )
  abort("oxiscope project-create failed") unless p_status.success?
  proj = JSON.parse(proj_out)
  dsn = proj.fetch("dsn")
  project_id = proj.fetch("project").fetch("id")
  puts "Created project #{project_id} DSN: #{dsn}"

  server_log = File.join(tmpdir, "oxiscope.log")
  server_pid = Process.spawn(
    OXISCOPE_BIN,
    "--data-dir", data_dir,
    "--host", "127.0.0.1",
    "--port", port.to_s,
    "serve",
    "--apm-flush-ms", "200",
    "--ui-dir", File.join(ROOT, "apps/oxiscope-app/.nsh/out/Oxiscope"),
    "--alert-webhook-url", "http://127.0.0.1:#{webhook_port}/hook",
    out: server_log, err: server_log
  )

  redis_pid = nil
  sidekiq_capsule = nil

  begin
    ready = false
    100.times do
      _res, _err, st = Open3.capture3(OXISCOPE_BIN, "--host", "127.0.0.1", "--port", port.to_s, "healthcheck")
      if st.success?
        ready = true
        break
      end
      sleep 0.05
    end
    abort("oxiscope server failed to become ready:\n#{File.read(server_log)}") unless ready

    if (redis_bin = find_redis_server)
      redis_port = free_port
      redis_dir = File.join(tmpdir, "redis")
      Dir.mkdir(redis_dir)
      redis_log = File.join(tmpdir, "redis.log")
      redis_pid = Process.spawn(
        redis_bin,
        "--port", redis_port.to_s,
        "--bind", "127.0.0.1",
        "--save", "",
        "--appendonly", "no",
        "--dir", redis_dir,
        out: redis_log, err: redis_log
      )
      50.times do
        begin
          TCPSocket.new("127.0.0.1", redis_port).close
          break
        rescue Errno::ECONNREFUSED
          sleep 0.05
        end
      end
      ENV["REDIS_URL"] = "redis://127.0.0.1:#{redis_port}/0"
      puts "Started ephemeral redis-server on 127.0.0.1:#{redis_port}"
    end

    ENV["SENTRY_DSN"] = dsn
    ENV["RAILS_DB_PATH"] = rails_db
    ENV["CAPTURE_WIRE_PATH"] = wire_path

    require_relative "app"
    rails_app = RailsShop.boot!(db_path: rails_db)
    mock = Rack::MockRequest.new(rails_app)

    2.times do
      r = mock.get("/api/products")
      abort("products failed: #{r.status} #{r.body}") unless r.status == 200
    end
    3.times { abort("orders/1 failed") unless mock.get("/orders/1").status == 200 }
    abort("checkout ok failed") unless mock.post("/checkouts", "HTTP_ACCEPT" => "application/json").status == 200
    fail_res = mock.post("/checkouts?fail=1")
    abort("expected 500 on checkout?fail=1, got #{fail_res.status}") unless fail_res.status == 500
    abort("reports/heavy failed") unless mock.get("/reports/heavy").status == 200

    # Exercise GraphQL endpoint (fast baseline, slow N+1 tail, and anonymous query)
    4.times do
      res = mock.post(
        "/graphql",
        "CONTENT_TYPE" => "application/json",
        "HTTP_ACCEPT" => "application/json",
        input: JSON.generate(
          operationName: "GetCatalogDashboard",
          query: "query GetCatalogDashboard { products { id } }",
          variables: { slow: false }
        )
      )
      abort("graphql fast failed: #{res.status}") unless res.status == 200
    end
    2.times do
      res = mock.post(
        "/graphql",
        "CONTENT_TYPE" => "application/json",
        "HTTP_ACCEPT" => "application/json",
        input: JSON.generate(
          operationName: "GetCatalogDashboard",
          query: "query GetCatalogDashboard { products { id } }",
          variables: { slow: true }
        )
      )
      abort("graphql slow failed: #{res.status}") unless res.status == 200
    end
    anon_gql = mock.post(
      "/graphql",
      "CONTENT_TYPE" => "application/json",
      "HTTP_ACCEPT" => "application/json",
      input: JSON.generate(query: "{ products { id } }")
    )
    abort("graphql anonymous failed: #{anon_gql.status}") unless anon_gql.status == 200

    OrderSyncJob.perform_now(1)

    if redis_pid
      sidekiq_capsule = Sidekiq.configure_embed do |sc|
        sc.redis = { url: ENV["REDIS_URL"] }
        sc.queues = %w[default]
        sc.concurrency = 2
        sc.logger = Logger.new(File::NULL)
        sc.error_handlers << Sentry::Sidekiq::ErrorHandler.new
        sc.server_middleware { |chain| chain.add Sentry::Sidekiq::SentryContextServerMiddleware }
        sc.client_middleware { |chain| chain.add Sentry::Sidekiq::SentryContextClientMiddleware }
      end
      sidekiq_capsule.run

      OrderFulfillmentWorker.perform_async(1)
      FailingWebhookWorker.perform_async(1)
      NightlySettlementCronWorker.perform_async

      60.times do
        break if Order.find(1).status == "fulfilled"
        sleep 0.05
      end
      abort("Sidekiq OrderFulfillmentWorker did not finish") unless Order.find(1).status == "fulfilled"
      # Give Sidekiq threads a brief beat to run FailingWebhookWorker & NightlySettlementCronWorker
      sleep 0.4
      sidekiq_capsule.stop
      sidekiq_capsule = nil
    else
      puts "redis-server not found; exercising Sidekiq middleware inline fallback"
      OrderFulfillmentWorker.new.perform(1)
      NightlySettlementCronWorker.new.perform
    end

    # Closing Sentry flushes background worker events, transactions, check-ins, and session aggregates cleanly.
    Sentry.close

    # Wait for error inbox drain + flush APM metrics, traces, release health & cron monitors.
    50.times do
      q = http_json(:get, "#{base_url}/api/v1/queue", token: api_token)
      break if q["pending_events"] == 0 && q["indexed_events"] >= 2
      sleep 0.05
    end
    flush_stats = http_json(:post, "#{base_url}/api/v1/apm/flush", token: api_token)
    puts "APM flush stats: #{flush_stats}"

    # Verify HTTP + Sidekiq APM endpoints with OTel/Sentry standard metrics (app, platform, apdex, user_misery, impact_score)
    endpoints = http_json(:get, "#{base_url}/api/v1/apm/endpoints?project_id=#{project_id}&limit=50", token: api_token)
    names = endpoints.fetch("items").map { |i| i["transaction"] }
    puts "Endpoints captured: #{names.join(', ')}"
    %w[
      ProductsController#index
      OrdersController#show
      CheckoutsController#create
      ReportsController#heavy
      OrderSyncJob
      graphql:GetCatalogDashboard
      graphql:[anonymous]
    ].each do |expected|
      raise "Missing expected transaction #{expected}; got #{names}" unless names.include?(expected)
    end
    gql_ep = endpoints["items"].find { |i| i["transaction"] == "graphql:GetCatalogDashboard" }
    raise "Expected graphql:GetCatalogDashboard json segment; got #{gql_ep}" unless gql_ep&.fetch("segments", [])&.any? { |s| s["segment"] == "json" }

    gql_fast = http_json(
      :get,
      "#{base_url}/api/v1/apm/endpoints/detail?project_id=#{project_id}&transaction=#{URI.encode_www_form_component('graphql:GetCatalogDashboard')}&latency_range=fastest&depth=5",
      token: api_token
    )
    gql_slow = http_json(
      :get,
      "#{base_url}/api/v1/apm/endpoints/detail?project_id=#{project_id}&transaction=#{URI.encode_www_form_component('graphql:GetCatalogDashboard')}&latency_range=slowest&depth=5",
      token: api_token
    )
    fast_ms = gql_fast.dig("aggregate_trace", "nodes", 0, "avg_duration_ms").to_f
    slow_ms = gql_slow.dig("aggregate_trace", "nodes", 0, "avg_duration_ms").to_f
    raise "Expected slowest aggregate trace (#{slow_ms}ms) >> fastest (#{fast_ms}ms)" unless slow_ms > fast_ms * 2.5
    slow_tree = gql_slow.dig("aggregate_trace", "tree_text").to_s
    raise "Expected collapsed middleware chain in aggregate trace; got:\n#{slow_tree}" unless slow_tree.include?("3 middleware layers")
    raise "Expected SELECT FROM products in slowest GraphQL tree; got:\n#{slow_tree}" unless slow_tree.include?("SELECT FROM products")
    gql_n1_issue = gql_slow.dig("aggregate_trace", "issues")&.find { |x| x["kind"] == "n_plus_one" }
    gql_n1_node = gql_n1_issue && gql_n1_issue["node_id"]
    raise "Expected N+1 issue node_id in GraphQL aggregate trace; got #{gql_slow['aggregate_trace']}" unless gql_n1_node
    puts "GraphQL + Aggregate Trace verified: fast=#{fast_ms}ms vs slow=#{slow_ms}ms, node_id=#{gql_n1_node}"
    orders_ep = endpoints["items"].find { |i| i["transaction"] == "OrdersController#show" }
    raise "Expected platform == ruby on OrdersController#show" unless orders_ep["platform"] == "ruby"
    raise "Expected impact_score & user_misery & apdex on OrdersController#show" unless orders_ep.key?("impact_score") && orders_ep.key?("user_misery") && orders_ep.key?("apdex")
    raise "Expected breakdown_ms.app on OrdersController#show" unless orders_ep.dig("breakdown_ms", "app").is_a?(Numeric)
    alloc_eps = http_json(:get, "#{base_url}/api/v1/apm/endpoints?project_id=#{project_id}&sort=allocations&limit=10", token: api_token)
    reports_ep = alloc_eps["items"].find { |i| i["transaction"] == "ReportsController#heavy" }
    raise "Expected high_allocations >= 10000 on ReportsController#heavy; got #{reports_ep}" unless reports_ep && reports_ep["avg_allocations"].to_f >= 10_000 && reports_ep["high_allocations"] == true

    job_endpoints = http_json(:get, "#{base_url}/api/v1/apm/endpoints?project_id=#{project_id}&op_class=job&limit=50", token: api_token)
    job_names = job_endpoints.fetch("items").map { |i| i["transaction"] }
    puts "Job endpoints (op_class=job): #{job_names.join(', ')}"
    if redis_pid
      raise "Expected Sidekiq::OrderFulfillmentWorker in job endpoints, got #{job_names}" unless job_names.any? { |n| n.include?("OrderFulfillmentWorker") }
    end

    orders_detail = http_json(
      :get,
      "#{base_url}/api/v1/apm/endpoints/detail?project_id=#{project_id}&transaction=#{URI.encode_www_form_component('OrdersController#show')}",
      token: api_token
    )
    raise "Expected N+1 count >= 1 on OrdersController#show" unless orders_detail["n_plus_one_count"] >= 1
    raise "Expected view breakdown > 0 on OrdersController#show" unless orders_detail["breakdown_ms"]["view"] > 0
    raise "Expected db breakdown > 0 on OrdersController#show" unless orders_detail["breakdown_ms"]["db"] > 0

    attributed_sql = orders_detail.fetch("sql_queries").find do |q|
      cs = q["call_stack"]
      cs.is_a?(Array) &&
        cs.any? { |f| f.include?("catalog_pricing_service.rb") } &&
        cs.any? { |f| f.include?("order_summary_presenter.rb") }
    end
    raise "Expected multi-frame SQL call_stack on OrdersController#show; got #{orders_detail['sql_queries']}" unless attributed_sql

    top_fns = orders_detail.fetch("top_functions")
    raise "Expected TaxSignatureCalculator#compute_digest in orders_detail top_functions; got #{top_fns}" unless top_fns.any? { |f| f["function"].to_s.include?("compute_digest") }

    profiled_entry = orders_detail.fetch("traces").find { |t| t["has_profile"] } || orders_detail.fetch("traces").first
    raise "Expected sampled trace on OrdersController#show" unless profiled_entry
    profiled_trace = http_json(:get, "#{base_url}/api/v1/apm/traces/#{profiled_entry['event_id']}", token: api_token)
    seq = profiled_trace.fetch("event_sequence")
    collapsed_n1 = seq.find { |item| item["count"].to_i >= 15 && item["is_n_plus_one"] == true && item["call_stack"].is_a?(Array) && !item["call_stack"].empty? }
    raise "Expected collapsed >= 15x N+1 SQL event_sequence item with call_stack; got #{seq}" unless collapsed_n1
    profile = profiled_trace["profile"]
    raise "Expected StackProf profile on #{profiled_entry['event_id']}; got #{profile}" unless profile && profile["sample_count"].to_i >= 3
    unless profile.fetch("top_functions").any? { |f| f["function"].to_s.include?("TaxSignatureCalculator") || f["function"].to_s.include?("compute_digest") }
      raise "Expected TaxSignatureCalculator in trace profile top_functions; got #{profile['top_functions']}"
    end
    puts "StackProf + multi-frame SQL verified: samples=#{profile['sample_count']}, collapsed_n1=#{collapsed_n1['count']}x, frames=#{collapsed_n1['call_stack'].length}"

    ui_res = Net::HTTP.get_response(URI.parse("#{base_url}/ui/"))
    raise "Expected GET /ui/ 200 HTML; got #{ui_res.code}" unless ui_res.is_a?(Net::HTTPSuccess) && ui_res.body.include?("Oxiscope")

    # Verify official rmcp Streamable HTTP `/mcp` authentication + tools/call (`get_trace_profile`)
    mcp_uri = URI.parse("#{base_url}/mcp")
    unauth_mcp = Net::HTTP.post(mcp_uri, "{}", "Content-Type" => "application/json")
    raise "Expected 401 on unauthenticated POST /mcp; got #{unauth_mcp.code}" unless unauth_mcp.code == "401"
    raise "Expected WWW-Authenticate Bearer on unauthenticated POST /mcp" unless unauth_mcp["www-authenticate"]&.include?("Bearer")

    parse_mcp_body = lambda do |raw|
      if raw.lstrip.start_with?("{")
        JSON.parse(raw)
      else
        data_lines = raw.lines.filter_map { |l| l.start_with?("data:") ? l.delete_prefix("data:").strip : nil }.reject(&:empty?)
        JSON.parse(data_lines.last || raise("Empty SSE MCP response: #{raw}"))
      end
    end

    mcp_init = Net::HTTP.post(
      mcp_uri,
      JSON.generate(
        jsonrpc: "2.0",
        id: 1,
        method: "initialize",
        params: {
          protocolVersion: "2025-11-25",
          capabilities: {},
          clientInfo: { name: "rails-e2e", version: "1.0" }
        }
      ),
      "Authorization" => "Bearer #{api_token}",
      "Content-Type" => "application/json",
      "Accept" => "application/json, text/event-stream"
    )
    raise "MCP initialize failed: #{mcp_init.code} #{mcp_init.body}" unless mcp_init.is_a?(Net::HTTPSuccess)
    session_id = mcp_init["mcp-session-id"]
    init_json = parse_mcp_body.call(mcp_init.body)
    raise "Expected serverInfo.name == oxiscope in MCP init: #{init_json}" unless init_json.dig("result", "serverInfo", "name") == "oxiscope"

    mcp_headers = {
      "Authorization" => "Bearer #{api_token}",
      "Content-Type" => "application/json",
      "Accept" => "application/json, text/event-stream"
    }
    mcp_headers["Mcp-Session-Id"] = session_id if session_id
    Net::HTTP.post(mcp_uri, JSON.generate(jsonrpc: "2.0", method: "notifications/initialized"), mcp_headers)

    mcp_prof = Net::HTTP.post(
      mcp_uri,
      JSON.generate(
        jsonrpc: "2.0",
        id: 2,
        method: "tools/call",
        params: { name: "get_trace_profile", arguments: { trace_id: profiled_entry["event_id"], in_app_only: true } }
      ),
      mcp_headers
    )
    raise "MCP get_trace_profile failed: #{mcp_prof.code} #{mcp_prof.body}" unless mcp_prof.is_a?(Net::HTTPSuccess)
    prof_rpc = parse_mcp_body.call(mcp_prof.body)
    prof_text = prof_rpc.dig("result", "content", 0, "text").to_s
    raise "Expected TaxSignatureCalculator in MCP get_trace_profile response; got #{prof_rpc}" unless prof_text.include?("TaxSignatureCalculator")

    mcp_node = Net::HTTP.post(
      mcp_uri,
      JSON.generate(
        jsonrpc: "2.0",
        id: 3,
        method: "tools/call",
        params: {
          name: "get_trace_node_detail",
          arguments: {
            project_id: project_id,
            transaction: "graphql:GetCatalogDashboard",
            latency_range: "slowest",
            node_id: gql_n1_node
          }
        }
      ),
      mcp_headers
    )
    raise "MCP get_trace_node_detail failed: #{mcp_node.code} #{mcp_node.body}" unless mcp_node.is_a?(Net::HTTPSuccess)
    node_rpc = parse_mcp_body.call(mcp_node.body)
    node_json = JSON.parse(node_rpc.dig("result", "content", 0, "text").to_s)
    unless node_json["is_n_plus_one"] == true && node_json.fetch("call_stack").any? { |f| f.include?("catalog_pricing_service.rb") }
      raise "Expected multi-frame N+1 call_stack in MCP get_trace_node_detail; got #{node_json}"
    end
    puts "Official rmcp Streamable HTTP `/mcp` + `get_trace_node_detail` verified!"

    n1 = http_json(:get, "#{base_url}/api/v1/apm/n-plus-one?project_id=#{project_id}", token: api_token)
    n1_top = n1.fetch("items").find { |i| i["transaction"] == "OrdersController#show" }
    raise "Expected OrdersController#show in N+1 offenders" unless n1_top
    puts "N+1 detected: #{n1_top['avg_calls_per_tx']}x #{n1_top['sample_sql']} @ #{n1_top['source_location']}"

    # Verify Unified Issues: both error issues (CheckoutGatewayError + WebhookDeliveryError) AND performance N+1 issues!
    err_issues = http_json(:get, "#{base_url}/api/v1/issues?project_id=#{project_id}&category=error", token: api_token)
    checkout_issue = err_issues["items"].find { |i| i["title"].include?("CheckoutGatewayError") }
    raise "Expected CheckoutGatewayError issue" unless checkout_issue
    if redis_pid
      raise "Expected Sidekiq WebhookDeliveryError issue" unless err_issues["items"].any? { |i| i["title"].include?("WebhookDeliveryError") }
    end

    perf_issues = http_json(:get, "#{base_url}/api/v1/issues?project_id=#{project_id}&category=performance", token: api_token)
    raise "Expected automatic N+1 performance issue" if perf_issues["items"].empty?
    unless perf_issues["items"].any? { |i| i["title"].include?("High Memory Allocations") }
      raise "Expected automatic High Memory Allocations performance issue; got #{perf_issues['items']}"
    end
    puts "Unified Performance Issues: #{perf_issues['items'].map { |i| i['title'] }.join(' | ')}"

    # Verify Deploy Timeline (`POST /api/v1/deploys` + auto-tracked `rails-shop@1.0.0`) & Trends (`GET /api/v1/apm/trends`)
    ingest_key = proj.fetch("project").fetch("ingest_key")
    http_json(
      :post,
      "#{base_url}/api/v1/deploys",
      headers: { "X-Oxiscope-Key" => ingest_key },
      body: { environment: "production", release: "rails-shop@0.9.0-gdeadbeef", description: "Baseline E2E deploy" }
    )
    deploys = http_json(:get, "#{base_url}/api/v1/deploys?project_id=#{project_id}", token: api_token)
    auto_dep = deploys.fetch("items").find { |d| d["release"] == "rails-shop@1.0.0" }
    api_dep = deploys.fetch("items").find { |d| d["release"] == "rails-shop@0.9.0-gdeadbeef" }
    raise "Expected auto-tracked deploy rails-shop@1.0.0; got #{deploys}" unless auto_dep && auto_dep["tx_count"].to_i >= 1 && !auto_dep["crash_free_rate"].nil?
    raise "Expected explicit API deploy with inferred SHA deadbeef; got #{deploys}" unless api_dep && api_dep["git_sha"] == "deadbeef"

    trends = http_json(:get, "#{base_url}/api/v1/apm/trends?project_id=#{project_id}", token: api_token)
    raise "Expected non-empty trend series; got #{trends}" if trends.fetch("series").empty?
    raise "Expected aligned deploys inside trends; got #{trends['deploys']}" if trends.fetch("deploys").empty?

    mcp_dep = Net::HTTP.post(
      mcp_uri,
      JSON.generate(jsonrpc: "2.0", id: 4, method: "tools/call", params: { name: "list_deploys", arguments: { project_id: project_id } }),
      mcp_headers
    )
    raise "MCP list_deploys failed: #{mcp_dep.code}" unless mcp_dep.is_a?(Net::HTTPSuccess)
    mcp_trd = Net::HTTP.post(
      mcp_uri,
      JSON.generate(jsonrpc: "2.0", id: 5, method: "tools/call", params: { name: "get_latency_trends", arguments: { project_id: project_id } }),
      mcp_headers
    )
    raise "MCP get_latency_trends failed: #{mcp_trd.code}" unless mcp_trd.is_a?(Net::HTTPSuccess)
    puts "Deploys + Latency Trends + High Allocations verified via HTTP & MCP!"

    # Verify Cron Monitors (`NightlySettlementCronWorker` check-in)
    monitors = http_json(:get, "#{base_url}/api/v1/monitors?project_id=#{project_id}", token: api_token)
    settlement_mon = monitors.fetch("items").find { |m| m["monitor_slug"] == "nightly-settlement" }
    raise "Expected nightly-settlement cron monitor; got #{monitors}" unless settlement_mon && settlement_mon["last_status"] == "ok"
    puts "Cron Monitor verified: #{settlement_mon['monitor_slug']} (#{settlement_mon['last_status']}, ok_count=#{settlement_mon['ok_count']})"

    # Verify Release Health (`rails-shop@1.0.0` auto session tracking)
    releases = http_json(:get, "#{base_url}/api/v1/releases?project_id=#{project_id}", token: api_token)
    rel = releases.fetch("items").find { |r| r["release"] == "rails-shop@1.0.0" }
    raise "Expected Release Health for rails-shop@1.0.0; got #{releases}" unless rel && rel["total_sessions"] >= 1
    puts "Release Health verified: #{rel['release']} sessions=#{rel['total_sessions']} crash_free=#{rel['crash_free_rate']}"

    # Verify Trace <-> Error correlation
    heavy_detail = http_json(
      :get,
      "#{base_url}/api/v1/apm/endpoints/detail?project_id=#{project_id}&transaction=#{URI.encode_www_form_component('ReportsController#heavy')}",
      token: api_token
    )
    raise "Expected high_allocations aggregate tree badge on ReportsController#heavy" unless heavy_detail.dig("aggregate_trace", "tree_text").to_s.include?("[alloc!")
    heavy_trace_id = heavy_detail.fetch("traces").first.fetch("event_id")
    heavy_trace = http_json(:get, "#{base_url}/api/v1/apm/traces/#{heavy_trace_id}", token: api_token)
    raise "Expected >= 120 spans on ReportsController#heavy" unless heavy_trace["span_count"] >= 120

    checkouts_detail = http_json(
      :get,
      "#{base_url}/api/v1/apm/endpoints/detail?project_id=#{project_id}&transaction=#{URI.encode_www_form_component('CheckoutsController#create')}",
      token: api_token
    )
    checkout_segs = checkouts_detail.fetch("segments", []).map { |s| s["segment"] }
    raise "Expected both json and error segments on CheckoutsController#create; got #{checkout_segs}" unless checkout_segs.include?("error") && checkout_segs.include?("json")
    checkouts_err_detail = http_json(
      :get,
      "#{base_url}/api/v1/apm/endpoints/detail?project_id=#{project_id}&transaction=#{URI.encode_www_form_component('CheckoutsController#create')}&segment=error",
      token: api_token
    )
    raise "Expected active_segment == error" unless checkouts_err_detail["active_segment"] == "error"
    raise "Expected error traces when filtering segment=error" if checkouts_err_detail.fetch("traces").empty?
    err_trace_entry = checkouts_detail.fetch("traces").find { |t| t["sample_reason"] == "error" }
    raise "Expected sampled error trace on CheckoutsController#create" unless err_trace_entry
    err_trace = http_json(:get, "#{base_url}/api/v1/apm/traces/#{err_trace_entry['event_id']}", token: api_token)
    raise "Expected linked error on failing checkout trace!" if err_trace.fetch("linked_errors").empty?
    failing_trace_id = err_trace.fetch("trace_id")

    # Verify Sentry Structured Logs + Agent CLI (`oxi` dual-mode + stdin pipe + diagnose + cross-signal context)
    ingest_key = proj.fetch("project").fetch("ingest_key")
    log_env = [
      JSON.generate({ sdk: { name: "sentry.ruby.rails" } }),
      JSON.generate({ type: "log" }),
      JSON.generate({
        items: [
          {
            timestamp: Time.now.to_f,
            level: "error",
            trace_id: failing_trace_id,
            body: "ActiveRecord pool saturated waiting 5000ms for order 1",
            attributes: { "service.name" => { value: "rails-shop", type: "string" } }
          }
        ]
      })
    ].join("\n")
    env_uri = URI.parse("#{base_url}/api/#{project_id}/envelope/?sentry_key=#{ingest_key}")
    env_res = Net::HTTP.post(env_uri, log_env, "Content-Type" => "application/x-sentry-envelope")
    raise "Sentry structured log envelope failed: #{env_res.code} #{env_res.body}" unless env_res.is_a?(Net::HTTPSuccess)

    cli_env = { "OXISCOPE_CONFIG_DIR" => File.join(tmpdir, "oxi-cfg") }
    run_oxi = ->(*args, stdin_data: nil) do
      out, err, st = Open3.capture3(cli_env, OXI_BIN, *args, stdin_data: stdin_data)
      raise "oxi #{args.join(' ')} failed (#{st.exitstatus}): #{err}" unless st.success?
      out
    end

    run_oxi.call("auth", "login", "--url", base_url, "--token", api_token, "--project", project_id.to_s)
    run_oxi.call("flush")
    schema = JSON.parse(run_oxi.call("schema"))
    raise "Expected schema logs command" unless schema.fetch("commands").any? { |c| c["name"] == "logs query" }

    run_oxi.call(
      "logs", "send", "--stdin", "--project", project_id.to_s, "--service", "rails-shop", "--trace-id", failing_trace_id,
      stdin_data: "ERROR Payment gateway timeout order=991 latency=420ms\n{\"level\":\"warn\",\"msg\":\"Retrying webhook delivery 2\",\"attempt\":2}\n"
    )
    pats = JSON.parse(run_oxi.call("logs", "patterns", "--project", project_id.to_s, "--level", "warn+"))
    raise "Expected clustered warning/error log patterns" if pats.fetch("items").empty?

    ctx = JSON.parse(run_oxi.call("issue", "context", checkout_issue.fetch("id")))
    raise "Expected >= 3 correlated logs in oxi issue context; got #{ctx['correlated_logs']}" unless ctx.fetch("correlated_logs").length >= 3

    tr_cli = JSON.parse(run_oxi.call("trace", failing_trace_id))
    raise "Expected correlated_logs on oxi trace" unless tr_cli.fetch("correlated_logs").length >= 3

    diag_json = JSON.parse(run_oxi.call("diagnose", "--project", project_id.to_s))
    raise "Expected non-empty diagnose findings" if diag_json.fetch("findings").empty?
    diag_md = run_oxi.call("diagnose", "--project", project_id.to_s, "--format", "md")
    raise "Expected Markdown header in diagnose --format md" unless diag_md.include?("## Oxiscope Diagnose:")
    puts "Agent CLI (`oxi`) verified: schema, logs send/patterns, issue context (correlated_logs=#{ctx['correlated_logs'].length}), trace, diagnose"

    # Verify Resolve -> Reopen (Regression) -> Webhook notification!
    patched = http_json(:patch, "#{base_url}/api/v1/issues/#{checkout_issue['id']}", token: api_token, body: { status: "resolved" })
    raise "Expected resolved status" unless patched["status"] == "resolved"

    # Re-trigger CheckoutGatewayError by re-initializing Sentry quickly in-process
    # (or posting to local rails_app after Sentry is still open — wait: Sentry.close was called above, so send via Net::HTTP?
    # Better: restart a lightweight Sentry client in-process or move this before Sentry.close!).
    Sentry.init do |c|
      c.dsn = dsn
      c.environment = "production"
      c.release = "rails-shop@1.0.0"
      c.traces_sample_rate = 1.0
      c.background_worker_threads = 1
    end
    fail_res2 = mock.post("/checkouts?fail=1")
    abort("expected 500 on second checkout?fail=1") unless fail_res2.status == 500
    Sentry.close

    40.times do
      q = http_json(:get, "#{base_url}/api/v1/queue", token: api_token)
      break if q["pending_events"] == 0
      sleep 0.05
    end
    reopened = http_json(:get, "#{base_url}/api/v1/issues/#{checkout_issue['id']}", token: api_token)
    raise "Expected regression to reopen issue; got #{reopened}" unless reopened["status"] == "unresolved" && reopened["regression_count"] >= 1

    30.times do
      break if alert_mutex.synchronize { received_alerts.any? { |a| a["event"] == "issue.regression" } }
      sleep 0.05
    end
    kinds = alert_mutex.synchronize { received_alerts.map { |a| a["event"] } }
    raise "Expected webhook issue.created & issue.regression; got #{kinds}" unless kinds.include?("issue.created") && kinds.include?("issue.regression")
    puts "Lifecycle & Webhooks verified: resolved -> regression (#{reopened['regression_count']}x), webhook events=#{kinds.uniq.join(',')}"

    puts "ALL RAILS-SHOP + SIDEKIQ E2E ASSERTIONS PASSED!"
  ensure
    sidekiq_capsule&.stop rescue nil
    if redis_pid
      Process.kill("TERM", redis_pid) rescue nil
      Process.wait(redis_pid) rescue nil
    end
    Process.kill("TERM", server_pid) rescue nil
    Process.wait(server_pid) rescue nil
    webhook_running = false
    webhook_server.close rescue nil
    webhook_thread.join(2) rescue nil
  end
end
