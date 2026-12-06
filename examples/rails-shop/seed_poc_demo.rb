# frozen_string_literal: true

require "json"
require "net/http"
require "open3"
require "securerandom"
require "tmpdir"
require "uri"

ROOT = File.expand_path("../..", __dir__)
OXISCOPE_URL = ENV.fetch("OXISCOPE_URL", "http://127.0.0.1:8080")
OXISCOPE_DATA_DIR = ENV["OXISCOPE_DATA_DIR"] || File.join(ROOT, "target/poc-demo-data")
OXISCOPE_BIN = ENV["OXISCOPE_BIN"] || begin
  rel = File.join(ROOT, "target/release/oxiscope")
  dbg = File.join(ROOT, "target/debug/oxiscope")
  File.exist?(rel) ? rel : dbg
end

def http_json(method, url, token: nil, headers: {}, body: nil)
  uri = URI.parse(url)
  http = Net::HTTP.new(uri.host, uri.port)
  req = case method
        when :get then Net::HTTP::Get.new(uri.request_uri)
        when :post then Net::HTTP::Post.new(uri.request_uri)
        else raise "unsupported method #{method}"
        end
  req["Authorization"] = "Bearer #{token}" if token
  headers.each { |k, v| req[k] = v }
  if body
    req["Content-Type"] ||= "application/json"
    req.body = body.is_a?(String) ? body : JSON.generate(body)
  end
  res = http.request(req)
  raise "HTTP #{res.code} for #{method.upcase} #{url}: #{res.body}" unless res.is_a?(Net::HTTPSuccess)

  res.body.empty? ? {} : JSON.parse(res.body)
end

api_token = ENV["OXISCOPE_TOKEN"]
if api_token.nil? || api_token.empty?
  abort("OXISCOPE_TOKEN missing and oxiscope binary not found at #{OXISCOPE_BIN}") unless File.exist?(OXISCOPE_BIN)

  cfg_out, st = Open3.capture2(
    OXISCOPE_BIN, "--data-dir", OXISCOPE_DATA_DIR, "--base-url", OXISCOPE_URL, "config"
  )
  abort("oxiscope config failed") unless st.success?
  api_token = JSON.parse(cfg_out).fetch("api_token")
end

def ensure_project(base_url, token, slug:, name:)
  existing = http_json(:get, "#{base_url}/api/v1/projects", token: token)
  found = existing.fetch("items", []).find { |p| p["slug"] == slug }
  return found if found

  created = http_json(
    :post,
    "#{base_url}/api/v1/projects",
    token: token,
    body: { slug: slug, name: name, base_url: base_url }
  )
  created.fetch("project")
end

def build_dsn(base_url, ingest_key, project_id)
  uri = URI.parse(base_url)
  port_part = (uri.port && ![80, 443].include?(uri.port)) ? ":#{uri.port}" : ""
  "#{uri.scheme}://#{ingest_key}@#{uri.host}#{port_part}/#{project_id}"
end

rails_proj = ensure_project(OXISCOPE_URL, api_token, slug: "rails-shop", name: "Rails Shop")
next_proj = ensure_project(OXISCOPE_URL, api_token, slug: "nextjs-web", name: "Next.js Web (OTLP)")

rails_dsn = build_dsn(OXISCOPE_URL, rails_proj.fetch("ingest_key"), rails_proj.fetch("id"))
puts "Seed target: #{OXISCOPE_URL}"
puts "Rails project: id=#{rails_proj['id']} dsn=#{rails_dsn}"
puts "Next.js project: id=#{next_proj['id']} slug=#{next_proj['slug']}"

Dir.mktmpdir("oxiscope-poc-seed-") do |tmpdir|
  ENV["SENTRY_DSN"] = rails_dsn
  ENV["RAILS_DB_PATH"] = File.join(tmpdir, "rails-poc.sqlite3")
  ENV.delete("CAPTURE_WIRE_PATH")

  require_relative "app"
  rails_app = RailsShop.boot!(db_path: ENV["RAILS_DB_PATH"])
  mock = Rack::MockRequest.new(rails_app)

  3.times { mock.get("/api/products") }
  5.times { mock.get("/orders/1") }
  2.times { mock.post("/checkouts", "HTTP_ACCEPT" => "application/json") }
  mock.post("/checkouts?fail=1")
  2.times { mock.get("/reports/heavy") }
  4.times do
    mock.post(
      "/graphql",
      "CONTENT_TYPE" => "application/json",
      "HTTP_ACCEPT" => "application/json",
      input: JSON.generate(
        operationName: "GetCatalogDashboard",
        query: "query GetCatalogDashboard { products { id } }",
        variables: { slow: false }
      )
    )
  end
  2.times do
    mock.post(
      "/graphql",
      "CONTENT_TYPE" => "application/json",
      "HTTP_ACCEPT" => "application/json",
      input: JSON.generate(
        operationName: "GetCatalogDashboard",
        query: "query GetCatalogDashboard { products { id } }",
        variables: { slow: true }
      )
    )
  end
  mock.post(
    "/graphql",
    "CONTENT_TYPE" => "application/json",
    "HTTP_ACCEPT" => "application/json",
    input: JSON.generate(query: "{ products { id } }")
  )
  OrderSyncJob.perform_now(1)
  OrderFulfillmentWorker.new.perform(1)
  NightlySettlementCronWorker.new.perform
  Sentry.close
end

# Also emit an OTLP HTTP/JSON trace with multi-frame code.stacktrace to demonstrate Next.js / Node parity.
now_ns = (Time.now.to_f * 1_000_000_000).to_i
otlp_trace_id = SecureRandom.hex(16)
otlp_payload = {
  resourceSpans: [
    {
      resource: {
        attributes: [
          { key: "service.name", value: { stringValue: "nextjs-web" } },
          { key: "telemetry.sdk.language", value: { stringValue: "javascript" } },
          { key: "deployment.environment.name", value: { stringValue: "production" } }
        ]
      },
      scopeSpans: [
        {
          spans: [
            {
              traceId: otlp_trace_id,
              spanId: "1111111111111111",
              name: "GET /checkout/[cartId]",
              kind: "SPAN_KIND_SERVER",
              startTimeUnixNano: (now_ns - 95_000_000).to_s,
              endTimeUnixNano: now_ns.to_s,
              attributes: [
                { key: "http.request.method", value: { stringValue: "GET" } },
                { key: "http.response.status_code", value: { intValue: "200" } }
              ],
              status: { code: "STATUS_CODE_OK" }
            },
            {
              traceId: otlp_trace_id,
              spanId: "2222222222222222",
              parentSpanId: "1111111111111111",
              name: "prisma.query OrderItem.findMany",
              kind: "SPAN_KIND_CLIENT",
              startTimeUnixNano: (now_ns - 80_000_000).to_s,
              endTimeUnixNano: (now_ns - 45_000_000).to_s,
              attributes: [
                { key: "db.system", value: { stringValue: "postgresql" } },
                { key: "db.statement", value: { stringValue: "SELECT * FROM order_items WHERE cart_id = $1" } },
                {
                  key: "code.stacktrace",
                  value: {
                    stringValue: [
                      "app/checkout/[cartId]/page.tsx:42:in CheckoutPage",
                      "lib/pricing/loadCartLines.ts:19:in loadCartLines",
                      "lib/db/prismaClient.ts:88:in queryOrderItems"
                    ].join("\n")
                  }
                }
              ]
            },
            {
              traceId: otlp_trace_id,
              spanId: "3333333333333333",
              parentSpanId: "1111111111111111",
              name: "fetch https://api.rails-shop.internal/orders/1",
              kind: "SPAN_KIND_CLIENT",
              startTimeUnixNano: (now_ns - 40_000_000).to_s,
              endTimeUnixNano: (now_ns - 10_000_000).to_s,
              attributes: [
                { key: "http.request.method", value: { stringValue: "GET" } },
                { key: "http.response.status_code", value: { intValue: "200" } }
              ]
            }
          ]
        }
      ]
    }
  ]
}
http_json(
  :post,
  "#{OXISCOPE_URL}/v1/traces",
  headers: { "X-Oxiscope-Key" => next_proj.fetch("ingest_key") },
  body: otlp_payload
)

# Record baseline + current deploy markers via API (`POST /api/v1/deploys`) for timeline alignment.
now_ms = (Time.now.to_f * 1000).to_i
http_json(
  :post,
  "#{OXISCOPE_URL}/api/v1/deploys",
  headers: { "X-Oxiscope-Key" => rails_proj.fetch("ingest_key") },
  body: {
    environment: "production",
    release: "rails-shop@0.9.0-gdeadbeef",
    deployed_at_ms: now_ms - (25 * 60_000),
    description: "Baseline release before catalog pricing rollout"
  }
)
http_json(
  :post,
  "#{OXISCOPE_URL}/api/v1/deploys",
  headers: { "X-Oxiscope-Key" => rails_proj.fetch("ingest_key") },
  body: {
    environment: "production",
    release: "rails-shop@1.0.0",
    deployed_at_ms: now_ms - (2 * 60_000),
    git_sha: "cafebabe42",
    description: "Order summary presenter + heavy export endpoint"
  }
)

# Flush rollups so OrdersController#show N+1, call stacks, and StackProf profiles are immediately queryable.
http_json(:post, "#{OXISCOPE_URL}/api/v1/apm/flush", token: api_token)

orders_detail = http_json(
  :get,
  "#{OXISCOPE_URL}/api/v1/apm/endpoints/detail?project_id=#{rails_proj['id']}&transaction=#{URI.encode_www_form_component('OrdersController#show')}",
  token: api_token
)
order_trace = orders_detail.fetch("traces").find { |t| t["has_profile"] } || orders_detail.fetch("traces").first
checkouts_detail = http_json(
  :get,
  "#{OXISCOPE_URL}/api/v1/apm/endpoints/detail?project_id=#{rails_proj['id']}&transaction=#{URI.encode_www_form_component('CheckoutsController#create')}",
  token: api_token
)
err_trace = checkouts_detail.fetch("traces").find { |t| t["sample_reason"] == "error" } || checkouts_detail.fetch("traces").first

log_items = []
if order_trace
  log_items << {
    timestamp: Time.now.to_f,
    level: "warn",
    trace_id: order_trace["trace_id"],
    body: "Detected unindexed N+1 product lookup inside OrderSummaryPresenter#present for order=1",
    attributes: { "service.name" => { value: "rails-shop", type: "string" } }
  }
end
if err_trace
  log_items << {
    timestamp: Time.now.to_f,
    level: "error",
    trace_id: err_trace["trace_id"],
    body: "Checkout gateway 504 upstream timeout while charging order=2",
    attributes: { "service.name" => { value: "rails-shop", type: "string" } }
  }
end

unless log_items.empty?
  env_payload = [
    JSON.generate({ sdk: { name: "sentry.ruby.rails" } }),
    JSON.generate({ type: "log" }),
    JSON.generate({ items: log_items })
  ].join("\n")
  uri = URI.parse("#{OXISCOPE_URL}/api/#{rails_proj['id']}/envelope/?sentry_key=#{rails_proj.fetch('ingest_key')}")
  res = Net::HTTP.post(uri, env_payload, "Content-Type" => "application/x-sentry-envelope")
  raise "Failed seeding correlated logs: #{res.code} #{res.body}" unless res.is_a?(Net::HTTPSuccess)
end

http_json(:post, "#{OXISCOPE_URL}/api/v1/apm/flush", token: api_token)
puts "Seed complete!"
puts "  Rails N+1 profiled trace: #{order_trace&.fetch('event_id', 'none')} (has_profile=#{order_trace&.fetch('has_profile', false)})"
puts "  OTLP Next.js trace_id:    #{otlp_trace_id}"
puts "  Web Studio URL:           #{OXISCOPE_URL}/ui/#token=#{api_token}"
