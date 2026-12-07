# frozen_string_literal: true

require_relative "oxiscope/version"

module Oxiscope
  class Configuration
    DISABLED_VALUES = %w[false 0 no off].freeze

    attr_accessor :enabled,
                  :app_root,
                  :max_stack_frames,
                  :ignored_path_prefixes,
                  :ignored_files,
                  :capture_sql_stacktrace,
                  :capture_allocations,
                  :capture_instantiation,
                  :sql_stacktrace_threshold_ms

    def initialize
      raw_enabled = ENV["OXISCOPE_ENABLED"].to_s.strip.downcase
      @enabled = raw_enabled.empty? || !DISABLED_VALUES.include?(raw_enabled)
      @app_root = nil
      @max_stack_frames = 8
      @ignored_path_prefixes = %w[vendor/ .bundle/ bin/ internal: <internal:]
      @ignored_files = %w[verify_e2e.rb seed_poc_demo.rb]
      @capture_sql_stacktrace = true
      @capture_allocations = true
      @capture_instantiation = true
      raw_threshold = ENV["OXISCOPE_SQL_STACKTRACE_THRESHOLD_MS"].to_s.strip
      @sql_stacktrace_threshold_ms = raw_threshold.empty? ? 0.0 : raw_threshold.to_f
    end
  end

  # Rack middleware that measures per-request Ruby object allocation deltas and
  # captures canonical response content-type tags onto active Sentry / OTel spans.
  class RackMiddleware
    def initialize(app)
      @app = app
    end

    def call(env)
      return @app.call(env) unless Oxiscope.enabled?

      Oxiscope.notify_request_start!
      capture_allocs = Oxiscope.config.capture_allocations && Oxiscope.recording_trace?
      alloc_start = capture_allocs ? ::GC.stat(:total_allocated_objects) : 0
      response_headers = nil
      status, response_headers, body = @app.call(env)
      [status, response_headers, body]
    ensure
      if capture_allocs
        alloc_delta = [::GC.stat(:total_allocated_objects) - alloc_start, 0].max
        content_type = extract_content_type(response_headers)
        Oxiscope.annotate_request_telemetry(
          allocations: alloc_delta,
          content_type: content_type
        )
      end
    end

    private

    def extract_content_type(headers)
      return nil unless headers.respond_to?(:[])

      ct = headers["content-type"] || headers["Content-Type"]
      return nil if ct.nil?

      str = ct.to_s.strip
      str.empty? ? nil : str
    end
  end

  # Sidekiq server middleware measuring per-job Ruby object allocation deltas and
  # propagating active trace context hooks.
  class SidekiqMiddleware
    def call(_worker, _job, _queue)
      return yield unless Oxiscope.enabled?

      Oxiscope.notify_request_start!
      capture_allocs = Oxiscope.config.capture_allocations && Oxiscope.recording_trace?
      alloc_start = capture_allocs ? ::GC.stat(:total_allocated_objects) : 0
      yield
    ensure
      if capture_allocs
        alloc_delta = [::GC.stat(:total_allocated_objects) - alloc_start, 0].max
        Oxiscope.annotate_request_telemetry(allocations: alloc_delta)
      end
    end
  end

  # Optional OpenTelemetry SpanProcessor (`add_span_processor(Oxiscope::OtelSpanProcessor.new)`).
  # Enriches mutable Span objects on start (before `on_finish` freezes them into SpanData).
  class OtelSpanProcessor
    def on_start(span, _parent_context = nil)
      return unless span && Oxiscope.enabled?
      return if span.respond_to?(:recording?) && !span.recording?

      name = span.respond_to?(:name) ? span.name.to_s : ""
      attrs = span.respond_to?(:attributes) && span.attributes.is_a?(Hash) ? span.attributes : {}
      db_span = attrs.key?("db.system") || attrs.key?("db.system.name") || attrs.key?("db.statement") || attrs.key?("db.query.text")
      http_client = span.respond_to?(:kind) && span.kind.to_s == "client" && (attrs.key?("http.request.method") || attrs.key?("url.full"))

      if db_span
        span.set_attribute("oxiscope.category", "db")
      elsif http_client
        span.set_attribute("oxiscope.category", "http")
      elsif name.start_with?("Rack::") || name.include?("::Middleware") || name.downcase.include?("middleware")
        span.set_attribute("oxiscope.category", "mw")
      end

      if Oxiscope.config.capture_sql_stacktrace && (db_span || http_client) && !attrs.key?("code.stacktrace")
        frames = Oxiscope.extract_in_app_stack(skip: 2)
        Oxiscope.apply_stack_to_otel_span(span, frames) unless frames.empty?
      end
    end

    def on_finish(_span); end

    def force_flush(timeout: nil)
      0
    end

    def shutdown(timeout: nil)
      0
    end
  end

  @internal_roots = ["#{__dir__}/"].freeze
  @request_start_hooks = []

  class << self
    def config
      @config ||= Configuration.new
    end

    def configure
      yield(config)
    end

    def enabled?
      config.enabled == true
    end

    def sentry_recording_transaction
      return nil unless enabled? && defined?(::Sentry) && ::Sentry.respond_to?(:get_current_scope)

      tx = ::Sentry.get_current_scope&.get_transaction
      return nil unless tx
      return nil if tx.respond_to?(:sampled) && tx.sampled == false

      tx
    end

    def otel_recording_span
      return nil unless enabled? && defined?(::OpenTelemetry::Trace)

      sp = ::OpenTelemetry::Trace.current_span
      sp if sp&.respond_to?(:recording?) && sp.recording?
    end

    def recording_trace?
      !sentry_recording_transaction.nil? || !otel_recording_span.nil?
    end

    def register_internal_root(path)
      return if path.nil? || path.to_s.empty?

      normalized = File.expand_path(path.to_s)
      normalized = "#{normalized}/" unless normalized.end_with?("/")
      @internal_roots = (@internal_roots + [normalized]).uniq
    end

    def on_request_start(&block)
      return unless block

      @request_start_hooks << block
    end

    def notify_request_start!
      return unless enabled?

      @request_start_hooks.each(&:call)
    end

    def active_trace_id
      return nil unless enabled?

      if (tx = sentry_recording_transaction)
        return tx.trace_id if tx.respond_to?(:trace_id) && tx.trace_id && !tx.trace_id.to_s.empty?
      end
      if (sp = otel_recording_span)
        ctx = sp.respond_to?(:context) ? sp.context : nil
        return ctx.hex_trace_id if ctx.respond_to?(:hex_trace_id)
      end
      nil
    end

    def install!(app_root: nil)
      config.app_root = app_root if app_root && !app_root.to_s.empty?
      return false unless enabled?
      return false if @installed

      if defined?(::Sidekiq) && ::Sidekiq.respond_to?(:configure_server)
        ::Sidekiq.configure_server do |cfg|
          cfg.server_middleware do |chain|
            if defined?(::Sentry::Sidekiq::SentryContextServerMiddleware) && chain.exists?(::Sentry::Sidekiq::SentryContextServerMiddleware)
              chain.insert_after(::Sentry::Sidekiq::SentryContextServerMiddleware, Oxiscope::SidekiqMiddleware)
            else
              chain.add(Oxiscope::SidekiqMiddleware)
            end
          end
        end
      end

      @installed = true
    end

    def reset!
      @installed = false
      @config = Configuration.new
    end

    def installed?
      @installed == true
    end

    def extract_in_app_stack(skip: 2)
      root = config.app_root.to_s
      root_prefix = root.empty? ? "" : (root.end_with?("/") ? root : "#{root}/")
      frames = []

      caller_locations(skip, 64)&.each do |loc|
        abs = loc.absolute_path || loc.path.to_s
        next if abs.empty? || @internal_roots.any? { |prefix| abs.start_with?(prefix) }
        next if config.ignored_path_prefixes.any? { |p| abs.start_with?(p) }

        if !root_prefix.empty?
          next unless abs.start_with?(root_prefix)

          rel = abs.delete_prefix(root_prefix)
        else
          next if abs.include?("/gems/") || abs.include?("/ruby/")

          rel = abs
        end

        next if config.ignored_path_prefixes.any? { |p| rel.start_with?(p) }
        next if config.ignored_files.include?(rel)

        frames << "#{rel}:#{loc.lineno}:in `#{loc.base_label}'"
        break if frames.length >= config.max_stack_frames
      end

      frames
    end

    def annotate_request_telemetry(allocations:, content_type: nil)
      return unless enabled?

      if (tx = sentry_recording_transaction)
        tx.set_measurement("oxiscope.allocations", allocations, "none") if tx.respond_to?(:set_measurement)
        tx.set_data("oxiscope.allocations", allocations) if tx.respond_to?(:set_data)
        if content_type && tx.respond_to?(:set_data)
          tx.set_data("http.response.content_type", content_type)
        end
      end

      if (span = otel_recording_span)
        span.set_attribute("oxiscope.allocations", allocations)
        span.set_attribute("http.response.content_type", content_type) if content_type
      end
    end

    # Emit a canonical middleware span that Oxiscope's aggregate tree collapses cleanly.
    def trace_middleware(name, &block)
      return block.call unless enabled?

      run = lambda do
        if sentry_recording_transaction
          ::Sentry.with_child_span(op: "middleware.rack", description: name.to_s) do |sp|
            sp&.set_data("oxiscope.category", "mw")
            block.call
          end
        else
          block.call
        end
      end

      if defined?(::OpenTelemetry::Trace) && otel_recording_span
        tracer = ::OpenTelemetry.tracer_provider.tracer("oxiscope", VERSION)
        tracer.in_span(name.to_s, attributes: { "oxiscope.category" => "mw" }) { run.call }
      else
        run.call
      end
    end

    # Attach canonical GraphQL attributes so Oxiscope promotes transactions to `graphql:<Operation>`.
    def trace_graphql(operation_name: nil, document: nil, &block)
      return block.call unless enabled?

      op_label = operation_name.to_s.empty? ? "[anonymous]" : operation_name.to_s
      if sentry_recording_transaction
        ::Sentry.with_child_span(op: "graphql.execute_query", description: "graphql.execute_query: #{op_label}") do |sp|
          if sp
            sp.set_data("graphql.operation.name", operation_name.to_s) unless operation_name.to_s.empty?
            sp.set_data("graphql.document", document.to_s) unless document.to_s.empty?
          end
          block.call
        end
      else
        block.call
      end
    end

    def apply_stack_to_otel_span(span, frames)
      return if frames.empty? || !span.respond_to?(:set_attribute)

      span.set_attribute("code.stacktrace", frames.join("\n"))
      if (top = parse_top_frame(frames.first))
        span.set_attribute("code.filepath", top[0])
        span.set_attribute("code.lineno", top[1]) if top[1]
        span.set_attribute("code.function", top[2]) if top[2]
      end
    end

    def parse_top_frame(frame)
      return nil unless frame.is_a?(String)

      if (m = frame.match(/\A(.+):(\d+):in [`']([^']+)'\z/))
        [m[1], m[2].to_i, m[3]]
      end
    end
  end
end
