# oxiscope-rails

Thin Rails integration for [`oxiscope`](https://rubygems.org/gems/oxiscope) ([GitHub](https://github.com/oxiscope/oxiscope)).

Built on top of the framework-free `oxiscope` core gem, `oxiscope-rails` plugs into **`sentry-ruby` / `sentry-rails`** or **`opentelemetry-sdk`** to emit canonical Oxiscope & OpenTelemetry attributes:

- Clean multi-frame `in_app` SQL call stacks (`code.stacktrace`, `call_stack`) stripping `vendor/` & SDK wrappers
- Per-request and per-SQL/instantiation-span CRuby object allocation deltas (`oxiscope.allocations`, with `GC.stat` approximate fallback) plus `oxiscope.gc_time_ms`
- Optional `Oxiscope::SentrySplitTransport` support (inherited from `oxiscope`) for zero-risk parallel adoption
- Response content-type inference (`http.response.content_type`) for `<segment>` rollups (`json` / `html` / `error`)
- Canonical category markers (`oxiscope.category`: `mw`, `db`) & GraphQL helpers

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

## Disabling & overhead guard

Set `OXISCOPE_ENABLED=false` (or `Oxiscope.configure { |c| c.enabled = false }`) to skip middleware/subscriber installation completely. SQL call-stack capture only walks `caller_locations` when an active sampled `Sentry` transaction contains a matching SQL span, and `OXISCOPE_SQL_STACKTRACE_THRESHOLD_MS` sets the minimum query duration in milliseconds (default `0.0`).
