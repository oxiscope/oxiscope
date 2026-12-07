# oxiscope

Thin, framework-free Ruby telemetry enricher for [Oxiscope](https://github.com/oxiscope/oxiscope).

Rather than replacing your existing tracing SDK with a proprietary agent, `oxiscope` plugs into **`sentry-ruby`** or **`opentelemetry-sdk`** to emit canonical Oxiscope & OpenTelemetry semantic attributes:

- Clean multi-frame `in_app` call stacks (`code.stacktrace`) stripping `vendor/`, `.bundle/`, and SDK wrappers
- Per-request and per-job GC object allocation deltas (`GC.stat(:total_allocated_objects)` -> `oxiscope.allocations`)
- Response content-type inference (`http.response.content_type`) for `<segment>` rollups
- Canonical category markers (`oxiscope.category`: `mw`, `db`, `http`), Sidekiq middleware, and GraphQL operation helpers

For Rails (`Railtie`, `ActiveSupport::Notifications` SQL/instantiation hooks, and `Rails.event` trace correlation), use the companion [`oxiscope-rails`](https://rubygems.org/gems/oxiscope-rails) gem.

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

## Disabling via configuration

Set `OXISCOPE_ENABLED=false` (or `0`/`no`/`off`) in the environment or `Oxiscope.configure { |c| c.enabled = false }` to make all middlewares, stack capture, and span processors inert. Unsampled requests short-circuit before walking `caller_locations`.
