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

Keep `SENTRY_DSN` pointed at your primary Sentry project and route APM items to Oxiscope additively.

### Option 1 (Recommended): `Oxiscope.split_traces_sampler(primary:, oxiscope:)`

Pass your existing primary Sentry sampler (or rate) and a separate Oxiscope sampler so Sentry keeps receiving the exact same transaction stream, quota, and extrapolated counts — even when endpoints or background jobs use different sampling rules:

```ruby
# Environment:
#   OXISCOPE_DSN=http://<ingest_key>@oxiscope.internal:8080/1

Sentry.init do |config|
  config.dsn = ENV["SENTRY_DSN"]
  config.transport.transport_class = Oxiscope::SentrySplitTransport if ENV["OXISCOPE_DSN"]
  config.traces_sampler = Oxiscope.split_traces_sampler(
    primary: ->(ctx) { ctx.dig(:transaction_context, :op) == "queue.process" ? 0.0 : 0.0025 },
    oxiscope: 0.05
  )
end
```

### Option 2: `upstream_traces_sample_rate` (cap vs. proportional share)

If you already control your SDK's `traces_sampler` separately, configure `Oxiscope.config.upstream_traces_sample_rate` to decide what fraction is forwarded upstream to Sentry:

- **`0.0` (default)**: Drops APM transactions upstream while still sending all errors, sessions, check-ins, and logs to Sentry.
- **Plain number (e.g. `0.0025`)**: Acts as a **flat cap** (`min(cap, sdk_rate)`). Note that if your app samples endpoint A at `1.0` and endpoint B at `0.1`, a flat `0.0025` cap sends both upstream at `0.0025` — changing endpoint B's share relative to its original rate.
- **2-argument callable (`|headers, transaction|`)**: Receives envelope `headers` and the `transaction` payload (Symbol/String-indifferent) so you can scale proportionally by `sdk_rate` (`share = primary_rate / traced_rate`) and inspect `transaction.dig("contexts", "trace", "op")`:

```ruby
share = 0.0025 / 0.05

Oxiscope.configure do |c|
  c.dsn = ENV["OXISCOPE_DSN"]
  c.upstream_traces_sample_rate = lambda do |headers, transaction|
    next 0.0 if transaction.dig("contexts", "trace", "op") == "queue.process"

    sdk_rate = headers.dig("trace", "sample_rate")
    sdk_rate ? sdk_rate.to_f * share : share
  end
end
```

1-argument callables (`lambda { |headers| ... }`) remain supported for backwards compatibility. Failures reaching Oxiscope are counted in `Oxiscope::SentrySplitTransport.stats` and never disrupt primary Sentry sends.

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
