# oxiscope-rails

Thin Rails/Ruby telemetry enricher for [Oxiscope](https://github.com/oxiscope/oxiscope).

Rather than replacing your existing tracing SDK with a proprietary agent, `oxiscope-rails` plugs into **`sentry-ruby` / `sentry-rails`** or **`opentelemetry-sdk`** (~200 LOC) to emit canonical Oxiscope & OpenTelemetry attributes:

- Clean multi-frame `in_app` SQL call stacks (`code.stacktrace`, `call_stack`) stripping `vendor/` & SDK wrappers
- Per-request object allocation deltas (`GC.stat(:total_allocated_objects)` -> `oxiscope.allocations`)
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
