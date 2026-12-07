# oxiscope

Thin, framework-free Ruby telemetry enricher for [Oxiscope](https://github.com/oxiscope/oxiscope).

Rather than replacing your existing tracing SDK with a proprietary agent, `oxiscope` plugs into **`sentry-ruby`** or **`opentelemetry-sdk`** to emit canonical Oxiscope & OpenTelemetry semantic attributes:

- Clean multi-frame `in_app` call stacks (`code.stacktrace`) stripping `vendor/`, `.bundle/`, and SDK wrappers
- Exact per-thread CRuby object allocation deltas via optional C extension (`RUBY_INTERNAL_EVENT_NEWOBJ`, falling back cleanly to `GC.stat(:total_allocated_objects)` with `oxiscope.allocations_approximate: true`) plus `GC.stat(:time)` (`oxiscope.gc_time_ms`)
- Optional `Oxiscope::SentrySplitTransport` for parallel evaluation (routes APM `transaction`/`profile`/`span` envelopes best-effort to Oxiscope while leaving primary Sentry error delivery untouched)
- Response content-type inference (`http.response.content_type`) for `<segment>` rollups
- Canonical category markers (`oxiscope.category`: `mw`, `db`, `http`, `view`), Sidekiq middleware, and GraphQL operation helpers

For Rails (`Railtie`, `ActiveSupport::Notifications` SQL/view/instantiation/middleware hooks, and `Rails.event` trace correlation), use the companion [`oxiscope-rails`](https://rubygems.org/gems/oxiscope-rails) gem.

## Usage with `opentelemetry-sdk`

```ruby
# Gemfile
gem "oxiscope"

OpenTelemetry::SDK.configure do |c|
  c.add_span_processor(Oxiscope::OtelSpanProcessor.new)
end
```

## Usage with Rack & `sentry-ruby`

```ruby
use Oxiscope::RackMiddleware
```

## Parallel evaluation with `Oxiscope::SentrySplitTransport`

Keep `SENTRY_DSN` pointed at your primary Sentry project and route APM items to Oxiscope additively:

```ruby
# Environment:
#   OXISCOPE_DSN=http://<ingest_key>@oxiscope.internal:8080/1
#   OXISCOPE_UPSTREAM_TRACES_SAMPLE_RATE=0.0025

Sentry.init do |config|
  config.dsn = ENV["SENTRY_DSN"]
  config.transport.transport_class = Oxiscope::SentrySplitTransport if ENV["OXISCOPE_DSN"]
end
```

Failures reaching Oxiscope are counted in `Oxiscope::SentrySplitTransport.stats` and never disrupt primary Sentry sends.

## Disabling via configuration

Set `OXISCOPE_ENABLED=false` (or `0`/`no`/`off`) in the environment or `Oxiscope.configure { |c| c.enabled = false }` to make all middlewares, stack capture, and span processors inert. Unsampled requests short-circuit before walking `caller_locations`.

## Mountable Dashboard Proxy (`Oxiscope::Web`)

Keep the Oxiscope server private inside your cluster and mount `Oxiscope::Web` behind your host application's authentication:

```ruby
# Environment:
#   OXISCOPE_URL=http://oxiscope.internal:8080   # optional if OXISCOPE_DSN is set
#   OXISCOPE_API_TOKEN=<api_token>               # from `oxiscope config`

# Rack (config.ru)
map "/oxiscope" do
  use MyAdminAuthMiddleware
  run Oxiscope::Web
end

# Sinatra / Hanami
map "/oxiscope" do
  use AdminAuth
  run Oxiscope::Web.new
end
```

By default, `Oxiscope::Web` exposes **only** read-only `GET /api/v1/*` routes and strips `ingest_key` from project responses. Issue status writes (`Resolve` / `Ignore` / `Reopen`) remain disabled unless `allow_writes: true` (or `OXISCOPE_WEB_ALLOW_WRITES=true`) is explicitly enabled, and it refuses to run unmounted at `/` in production.
