# oxiscope-rails

Thin Rails integration for [`oxiscope`](https://rubygems.org/gems/oxiscope) ([GitHub](https://github.com/oxiscope/oxiscope)).

Built on top of the framework-free `oxiscope` core gem, `oxiscope-rails` plugs into **`sentry-ruby` / `sentry-rails`** or **`opentelemetry-sdk`** to emit canonical Oxiscope & OpenTelemetry attributes:

- Clean multi-frame `in_app` SQL call stacks (`code.stacktrace`, `call_stack`) stripping `vendor/` & SDK wrappers
- Per-request and per-SQL-span CRuby object allocation deltas (`oxiscope.allocations`, with `GC.stat` approximate fallback) plus `oxiscope.gc_time_ms`
- Opt-in child span subscribers (all off by default, with per-group duration thresholds) for Rails views (`template.render_partial`, `template.render_collection`, `template.render_layout`), ActiveRecord instantiation (`db.orm.instantiate`), and Rack middlewares (`middleware.rack`)
- Optional `Oxiscope::SentrySplitTransport` support (inherited from `oxiscope`) for zero-risk parallel adoption
- Response content-type inference (`http.response.content_type`) for `<segment>` rollups (`json` / `html` / `error`)
- Canonical category markers (`oxiscope.category`: `mw`, `db`, `view`) & GraphQL helpers

## Usage with `sentry-rails`

```ruby
# Gemfile
gem "sentry-ruby"
gem "sentry-rails"
gem "oxiscope-rails"
```

Zero extra setup inside Rails (the Railtie registers `RackMiddleware` and ActiveSupport subscribers automatically). For standalone scripts:

```ruby
require "oxiscope-rails"
Oxiscope::Rails.install!(app_root: __dir__)
```

## Usage with `opentelemetry-sdk`

```ruby
OpenTelemetry::SDK.configure do |c|
  c.add_span_processor(Oxiscope::Rails::OtelSpanProcessor.new)
end
```

## Opt-in Rails Span Subscribers (Views, ORM Instantiation, Middleware)

Because `sentry-rails` captures `render_template.action_view` and `sql.active_record` by default while omitting partials, collections, layouts, record instantiation, and individual Rack middlewares, `oxiscope-rails` adds **five opt-in span subscriber groups** (**all disabled by default**):

| Group Flag (`Oxiscope.configure`) | ENV Override | Rails Event | Canonical Span `op` & Attributes | Threshold Config (`>= ms`, default `0.0`) |
| --- | --- | --- | --- | --- |
| `capture_partials` | `OXISCOPE_CAPTURE_PARTIALS` | `render_partial.action_view` | `template.render_partial` (`oxiscope.category: view`) | `partial_threshold_ms` / `OXISCOPE_PARTIAL_THRESHOLD_MS` |
| `capture_collections` | `OXISCOPE_CAPTURE_COLLECTIONS` | `render_collection.action_view` | `template.render_collection` (`count`, `cache_hits`, `oxiscope.category: view`) | `collection_threshold_ms` / `OXISCOPE_COLLECTION_THRESHOLD_MS` |
| `capture_layouts` | `OXISCOPE_CAPTURE_LAYOUTS` | `render_layout.action_view` | `template.render_layout` (`oxiscope.category: view`) | `layout_threshold_ms` / `OXISCOPE_LAYOUT_THRESHOLD_MS` |
| `capture_instantiation` | `OXISCOPE_CAPTURE_INSTANTIATION` | `instantiation.active_record` | `db.orm.instantiate` (`record_count`, `class_name`, `oxiscope.category: db`) | `instantiation_threshold_ms` / `OXISCOPE_INSTANTIATION_THRESHOLD_MS` |
| `capture_middleware` | `OXISCOPE_CAPTURE_MIDDLEWARE` | `process_middleware.action_dispatch` | `middleware.rack` (`oxiscope.category: mw`) | `middleware_threshold_ms` / `OXISCOPE_MIDDLEWARE_THRESHOLD_MS` |

Example initializer (`config/initializers/oxiscope.rb`) with production thresholds to stay well under Sentry's 1000-span per-transaction limit:

```ruby
Oxiscope.configure do |c|
  c.capture_partials = true
  c.partial_threshold_ms = 2.0

  c.capture_collections = true
  c.collection_threshold_ms = 1.0

  c.capture_layouts = true
  c.layout_threshold_ms = 0.0

  c.capture_instantiation = true
  c.instantiation_threshold_ms = 2.0

  c.capture_middleware = true
  c.middleware_threshold_ms = 1.0 # filters pass-through middleware layers by own duration
end
```

When enabled in `config/initializers/*` or via `OXISCOPE_CAPTURE_MIDDLEWARE=true`, the Railtie subscribes to `process_middleware.action_dispatch` before `:build_middleware_stack` so `ActionDispatch::MiddlewareStack` instruments middleware layers automatically. Unsampled requests short-circuit with zero span allocation, and threshold-filtered events are dropped before adding spans to the transaction recorder.

## Mountable Dashboard (`Oxiscope::Web` / `Oxiscope::Rails::Web`)

Mount the Oxiscope Studio dashboard inside your Rails router behind your existing admin authentication (`Devise`, `warden`, `HTTP Basic`, etc.) so your Oxiscope server never needs public exposure or per-browser `api_token` prompts:

```ruby
# Environment:
#   OXISCOPE_URL=http://oxiscope.internal:8080   # or inferred from OXISCOPE_DSN
#   OXISCOPE_API_TOKEN=<api_token>               # stays server-side only

# config/routes.rb
authenticate :user, ->(u) { u.admin? } do
  mount Oxiscope::Web => "/oxiscope"
end
```

Reads only (`GET /api/v1/*`, `/ui/`, `/ui/*`) are proxied by default with `ingest_key` redacted and `/mcp` / ingest endpoints blocked. To allow issue status mutations (`Resolve` / `Ignore` / `Reopen`), pass `Oxiscope::Web.new(allow_writes: true)` or set `OXISCOPE_WEB_ALLOW_WRITES=true`.

## Parallel Evaluation Beside Sentry

When keeping `SENTRY_DSN` pointed at Sentry while routing Rails + Sidekiq APM to Oxiscope via `Oxiscope::SentrySplitTransport`, wrap your existing primary sampler with `Oxiscope.split_traces_sampler(primary:, oxiscope:)` (or pass a 2-argument `lambda { |headers, transaction| ... }` to `Oxiscope.config.upstream_traces_sample_rate`) so Sentry's existing quota and `queue.process` job exclusions remain untouched:

```ruby
Sentry.init do |config|
  config.dsn = ENV["SENTRY_DSN"]
  config.transport.transport_class = Oxiscope::SentrySplitTransport if ENV["OXISCOPE_DSN"]
  config.traces_sampler = Oxiscope.split_traces_sampler(
    primary: ->(ctx) { ctx.dig(:transaction_context, :op) == "queue.process" ? 0.0 : 0.0025 },
    oxiscope: 0.05
  )
end
```

## Disabling & overhead guard

Set `OXISCOPE_ENABLED=false` (or `Oxiscope.configure { |c| c.enabled = false }`) to skip middleware/subscriber installation completely. SQL call-stack capture only walks `caller_locations` when an active sampled `Sentry` transaction contains a matching SQL span, and `OXISCOPE_SQL_STACKTRACE_THRESHOLD_MS` sets the minimum query duration in milliseconds (default `0.0`).
