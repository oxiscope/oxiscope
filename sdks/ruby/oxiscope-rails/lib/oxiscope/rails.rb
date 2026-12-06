# frozen_string_literal: true

require_relative "rails/version"

module Oxiscope
  module Rails
    class Configuration
      attr_accessor :app_root,
                    :max_stack_frames,
                    :ignored_path_prefixes,
                    :ignored_files,
                    :capture_sql_stacktrace,
                    :capture_allocations,
                    :capture_instantiation,
                    :sql_stacktrace_threshold_ms

      def initialize
        @app_root = nil
        @max_stack_frames = 8
        @ignored_path_prefixes = %w[vendor/ .bundle/ bin/ internal: <internal:]
        @ignored_files = %w[verify_e2e.rb seed_poc_demo.rb]
        @capture_sql_stacktrace = true
        @capture_allocations = true
        @capture_instantiation = true
        @sql_stacktrace_threshold_ms = 0.0
      end
    end

    # Rack middleware that measures per-request Ruby object allocation deltas and
    # captures canonical response content-type tags onto active Sentry / OTel spans.
    class RackMiddleware
      def initialize(app)
        @app = app
      end

      def call(env)
        capture_allocs = Oxiscope::Rails.config.capture_allocations
        alloc_start = capture_allocs ? ::GC.stat(:total_allocated_objects) : 0
        response_headers = nil
        status, response_headers, body = @app.call(env)
        [status, response_headers, body]
      ensure
        if capture_allocs
          alloc_delta = [::GC.stat(:total_allocated_objects) - alloc_start, 0].max
          content_type = extract_content_type(response_headers)
          Oxiscope::Rails.annotate_request_telemetry(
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

    # Optional OpenTelemetry SpanProcessor (`add_span_processor(Oxiscope::Rails::OtelSpanProcessor.new)`).
    # Enriches mutable Span objects on start (before `on_finish` freezes them into SpanData).
    class OtelSpanProcessor
      def on_start(span, _parent_context = nil)
        return unless span

        name = span.respond_to?(:name) ? span.name.to_s : ""
        attrs = span.respond_to?(:attributes) && span.attributes.is_a?(Hash) ? span.attributes : {}
        db_span = attrs.key?("db.system") || attrs.key?("db.statement") || attrs.key?("db.query.text")
        http_client = span.respond_to?(:kind) && span.kind.to_s == "client" && (attrs.key?("http.request.method") || attrs.key?("url.full"))

        if db_span
          span.set_attribute("oxiscope.category", "db")
        elsif http_client
          span.set_attribute("oxiscope.category", "http")
        elsif name.start_with?("Rack::") || name.include?("::Middleware") || name.downcase.include?("middleware")
          span.set_attribute("oxiscope.category", "mw")
        end

        if Oxiscope::Rails.config.capture_sql_stacktrace && (db_span || http_client) && !attrs.key?("code.stacktrace")
          frames = Oxiscope::Rails.extract_in_app_stack(skip: 2)
          Oxiscope::Rails.apply_stack_to_otel_span(span, frames) unless frames.empty?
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

    GEM_LIB_ROOT = "#{File.expand_path("..", __dir__)}/".freeze

    class << self
      def config
        @config ||= Configuration.new
      end

      def configure
        yield(config)
      end

      def install!(app_root: nil)
        config.app_root = app_root if app_root && !app_root.to_s.empty?
        return false if @installed

        if defined?(::ActiveSupport::Notifications)
          @subscriptions ||= []
          @subscriptions << ::ActiveSupport::Notifications.subscribe("sql.active_record") do |*args|
            handle_sql_notification(args)
          end
          if config.capture_instantiation
            @subscriptions << ::ActiveSupport::Notifications.subscribe("instantiation.active_record") do |*args|
              handle_instantiation_notification(args)
            end
          end
        end

        @installed = true
      end

      def reset!
        if @subscriptions && defined?(::ActiveSupport::Notifications)
          @subscriptions.each { |sub| ::ActiveSupport::Notifications.unsubscribe(sub) }
        end
        @subscriptions = []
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
          next if abs.empty? || abs.start_with?(GEM_LIB_ROOT)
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
        if defined?(::Sentry)
          tx = ::Sentry.get_current_scope&.get_transaction
          if tx
            tx.set_measurement("oxiscope.allocations", allocations, "none") if tx.respond_to?(:set_measurement)
            tx.set_data("oxiscope.allocations", allocations) if tx.respond_to?(:set_data)
            if content_type && tx.respond_to?(:set_data)
              tx.set_data("http.response.content_type", content_type)
            end
          end
        end

        if defined?(::OpenTelemetry::Trace)
          span = ::OpenTelemetry::Trace.current_span
          if span&.respond_to?(:recording?) && span.recording?
            span.set_attribute("oxiscope.allocations", allocations)
            span.set_attribute("http.response.content_type", content_type) if content_type
          end
        end
      end

      # Emit a canonical middleware span that Oxiscope's aggregate tree collapses cleanly.
      def trace_middleware(name, &block)
        run = lambda do
          if defined?(::Sentry) && ::Sentry.get_current_scope&.get_transaction
            ::Sentry.with_child_span(op: "middleware.rack", description: name.to_s) do |sp|
              sp&.set_data("oxiscope.category", "mw")
              block.call
            end
          else
            block.call
          end
        end

        if defined?(::OpenTelemetry::Trace)
          tracer = ::OpenTelemetry.tracer_provider.tracer("oxiscope-rails", VERSION)
          tracer.in_span(name.to_s, attributes: { "oxiscope.category" => "mw" }) { run.call }
        else
          run.call
        end
      end

      # Attach canonical GraphQL attributes so Oxiscope promotes transactions to `graphql:<Operation>`.
      def trace_graphql(operation_name: nil, document: nil, &block)
        op_label = operation_name.to_s.empty? ? "[anonymous]" : operation_name.to_s
        if defined?(::Sentry) && ::Sentry.get_current_scope&.get_transaction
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

      private

      def handle_sql_notification(args)
        return unless config.capture_sql_stacktrace

        payload = args.last
        return if payload.is_a?(Hash) && %w[SCHEMA TRANSACTION].include?(payload[:name].to_s)

        if args.length >= 3 && args[1].respond_to?(:to_f) && args[2].respond_to?(:to_f)
          dur_ms = (args[2].to_f - args[1].to_f) * 1000.0
          return if dur_ms < config.sql_stacktrace_threshold_ms.to_f
        end

        frames = extract_in_app_stack(skip: 2)
        return if frames.empty?

        if defined?(::Sentry)
          spans = ::Sentry.get_current_scope&.get_transaction&.span_recorder&.spans
          span = spans&.reverse_each&.find { |s| s.op.to_s.start_with?("db") }
          if span
            span.set_data("call_stack", frames)
            span.set_data("code.stacktrace", frames.join("\n"))
            span.set_data("oxiscope.category", "db")
            if (top = parse_top_frame(frames.first))
              span.set_data("code.filepath", top[0]) unless span.data["code.filepath"]
              span.set_data("code.lineno", top[1]) if top[1] && !span.data["code.lineno"]
              span.set_data("code.function", top[2]) if top[2] && !span.data["code.function"]
            end
          end
        end

        if defined?(::OpenTelemetry::Trace)
          span = ::OpenTelemetry::Trace.current_span
          if span&.respond_to?(:recording?) && span.recording?
            apply_stack_to_otel_span(span, frames)
            span.set_attribute("oxiscope.category", "db")
          end
        end
      end

      def handle_instantiation_notification(args)
        payload = args.last
        return unless payload.is_a?(Hash) && payload[:record_count].to_i > 0

        if defined?(::Sentry)
          spans = ::Sentry.get_current_scope&.get_transaction&.span_recorder&.spans
          span = spans&.reverse_each&.find { |s| s.op.to_s == "instantiation.active_record" }
          span&.set_data("oxiscope.category", "db")
          span&.set_data("db.orm.record_count", payload[:record_count].to_i)
        end
      end

      def parse_top_frame(frame)
        return nil unless frame.is_a?(String)

        if (m = frame.match(/\A(.+):(\d+):in [`']([^']+)'\z/))
          [m[1], m[2].to_i, m[3]]
        end
      end
    end

    if defined?(::Rails::Railtie)
      class Railtie < ::Rails::Railtie
        initializer "oxiscope_rails.middleware", before: :build_middleware_stack do |app|
          Oxiscope::Rails.configure { |c| c.app_root ||= app.root.to_s }
          app.config.middleware.use Oxiscope::Rails::RackMiddleware
        end

        config.after_initialize do |app|
          Oxiscope::Rails.install!(app_root: app.root.to_s)
        end
      end
    end
  end
end
