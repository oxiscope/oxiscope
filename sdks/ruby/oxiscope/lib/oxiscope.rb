# frozen_string_literal: true

require_relative "oxiscope/version"

begin
  require "oxiscope/oxiscope_native"
rescue LoadError
  # Native CRuby NEWOBJ counter extension is optional; GC.stat fallback applies.
end

module Oxiscope
  autoload :SentrySplitTransport, "oxiscope/sentry_split_transport"
  autoload :Web, "oxiscope/web"

  unless const_defined?(:NativeAllocations, false)
    module NativeAllocations
      module_function

      def available?
        false
      end

      def active?
        false
      end
    end
  end

  class Configuration
    DISABLED_VALUES = %w[false 0 no off].freeze
    TRUE_VALUES = %w[true 1 yes on].freeze

    attr_accessor :enabled,
                  :app_root,
                  :max_stack_frames,
                  :ignored_path_prefixes,
                  :ignored_files,
                  :capture_sql_stacktrace,
                  :capture_allocations,
                  :capture_instantiation,
                  :capture_partials,
                  :capture_collections,
                  :capture_layouts,
                  :capture_middleware,
                  :sql_stacktrace_threshold_ms,
                  :instantiation_threshold_ms,
                  :partial_threshold_ms,
                  :collection_threshold_ms,
                  :layout_threshold_ms,
                  :middleware_threshold_ms,
                  :dsn,
                  :upstream_traces_sample_rate,
                  :mirror_errors,
                  :native_allocations,
                  :url,
                  :api_token,
                  :web_allow_writes

    def initialize
      @enabled = env_bool("OXISCOPE_ENABLED", default: true)
      @app_root = nil
      @max_stack_frames = 8
      @ignored_path_prefixes = %w[vendor/ .bundle/ bin/ internal: <internal:]
      @ignored_files = %w[verify_e2e.rb seed_poc_demo.rb]
      @capture_sql_stacktrace = true
      @capture_allocations = true
      @capture_instantiation = env_bool("OXISCOPE_CAPTURE_INSTANTIATION", default: false)
      @capture_partials = env_bool("OXISCOPE_CAPTURE_PARTIALS", default: false)
      @capture_collections = env_bool("OXISCOPE_CAPTURE_COLLECTIONS", default: false)
      @capture_layouts = env_bool("OXISCOPE_CAPTURE_LAYOUTS", default: false)
      @capture_middleware = env_bool("OXISCOPE_CAPTURE_MIDDLEWARE", default: false)
      @sql_stacktrace_threshold_ms = env_float("OXISCOPE_SQL_STACKTRACE_THRESHOLD_MS", default: 0.0)
      @instantiation_threshold_ms = env_float("OXISCOPE_INSTANTIATION_THRESHOLD_MS", default: 0.0)
      @partial_threshold_ms = env_float("OXISCOPE_PARTIAL_THRESHOLD_MS", default: 0.0)
      @collection_threshold_ms = env_float("OXISCOPE_COLLECTION_THRESHOLD_MS", default: 0.0)
      @layout_threshold_ms = env_float("OXISCOPE_LAYOUT_THRESHOLD_MS", default: 0.0)
      @middleware_threshold_ms = env_float("OXISCOPE_MIDDLEWARE_THRESHOLD_MS", default: 0.0)

      raw_dsn = ENV["OXISCOPE_DSN"].to_s.strip
      @dsn = raw_dsn.empty? ? nil : raw_dsn

      raw_upstream_rate = ENV["OXISCOPE_UPSTREAM_TRACES_SAMPLE_RATE"].to_s.strip
      @upstream_traces_sample_rate =
        if raw_upstream_rate.empty?
          0.0
        else
          raw_upstream_rate.to_f.clamp(0.0, 1.0)
        end

      @mirror_errors = env_bool("OXISCOPE_MIRROR_ERRORS", default: false)
      @native_allocations = env_bool("OXISCOPE_NATIVE_ALLOCATIONS", default: true)

      raw_url = ENV["OXISCOPE_URL"].to_s.strip
      @url = if !raw_url.empty?
               raw_url.sub(%r{/+\z}, "")
             else
               infer_origin_from_dsn(@dsn)
             end

      raw_token = ENV["OXISCOPE_API_TOKEN"].to_s.strip
      @api_token = raw_token.empty? ? nil : raw_token
      @web_allow_writes = env_bool("OXISCOPE_WEB_ALLOW_WRITES", default: false)
    end

    private

    def infer_origin_from_dsn(dsn)
      return nil if dsn.nil? || dsn.empty?

      require "uri"
      uri = URI.parse(dsn)
      return nil unless %w[http https].include?(uri.scheme) && uri.host && !uri.host.empty?

      default_port = (uri.scheme == "http" && uri.port == 80) || (uri.scheme == "https" && uri.port == 443)
      port_part = (uri.port && !default_port) ? ":#{uri.port}" : ""
      "#{uri.scheme}://#{uri.host}#{port_part}"
    rescue URI::InvalidURIError
      nil
    end

    def env_bool(key, default:)
      raw = ENV[key].to_s.strip.downcase
      return default if raw.empty?
      return false if DISABLED_VALUES.include?(raw)
      return true if TRUE_VALUES.include?(raw)

      default
    end

    def env_float(key, default: 0.0)
      raw = ENV[key].to_s.strip
      return default if raw.empty?

      val = raw.to_f
      val >= 0.0 ? val : 0.0
    end
  end

  # Rack middleware that measures per-request Ruby object allocation deltas,
  # GC time deltas, and canonical response content-type tags onto active Sentry / OTel spans.
  class RackMiddleware
    def initialize(app)
      @app = app
    end

    def call(env)
      return @app.call(env) unless Oxiscope.enabled?

      Oxiscope.notify_request_start!
      capture_allocs = Oxiscope.config.capture_allocations && Oxiscope.recording_trace?
      use_native = capture_allocs && Oxiscope.native_allocations_enabled?
      alloc_start = if capture_allocs
                      use_native ? Oxiscope::NativeAllocations.start! : ::GC.stat(:total_allocated_objects)
                    else
                      0
                    end
      gc_start = capture_allocs ? Oxiscope.read_gc_time_ms : 0
      response_headers = nil
      status, response_headers, body = @app.call(env)
      [status, response_headers, body]
    ensure
      if Oxiscope.recording_trace?
        alloc_delta = nil
        gc_time_ms = nil
        if capture_allocs
          alloc_delta = if use_native
                          Oxiscope::NativeAllocations.finish!(alloc_start)
                        else
                          [::GC.stat(:total_allocated_objects) - alloc_start, 0].max
                        end
          gc_time_ms = [Oxiscope.read_gc_time_ms - gc_start, 0].max
        end
        content_type = extract_content_type(response_headers)
        http_route = extract_http_route(env)
        handler = extract_handler_name(env)
        Oxiscope.annotate_request_telemetry(
          allocations: alloc_delta,
          content_type: content_type,
          allocations_approximate: !use_native,
          gc_time_ms: gc_time_ms,
          http_route: http_route,
          handler: handler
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

    def extract_http_route(env)
      return nil unless env.is_a?(Hash)

      sinatra_route = env["sinatra.route"].to_s.strip
      return sinatra_route unless sinatra_route.empty?

      pattern = env["action_dispatch.route_uri_pattern"].to_s.strip
      return nil if pattern.empty?

      cleaned = pattern.sub(/\(\.:format\)\z/, "")
      method = env["REQUEST_METHOD"].to_s.strip.upcase
      method.empty? ? cleaned : "#{method} #{cleaned}"
    end

    def extract_handler_name(env)
      return nil unless env.is_a?(Hash)

      params = env["action_dispatch.request.parameters"]
      return nil unless params.is_a?(Hash)

      controller = (params["controller"] || params[:controller]).to_s.strip
      action = (params["action"] || params[:action]).to_s.strip
      return nil if controller.empty? || action.empty?

      camel = controller.split("/").map do |part|
        part.split("_").map { |w| w.empty? ? "" : "#{w[0].upcase}#{w[1..]}" }.join
      end.join("::")
      "#{camel}Controller##{action}"
    end
  end

  # Sidekiq server middleware measuring per-job Ruby object allocation deltas and
  # propagating active trace context hooks.
  class SidekiqMiddleware
    def call(_worker, _job, _queue)
      return yield unless Oxiscope.enabled?

      Oxiscope.notify_request_start!
      capture_allocs = Oxiscope.config.capture_allocations && Oxiscope.recording_trace?
      use_native = capture_allocs && Oxiscope.native_allocations_enabled?
      alloc_start = if capture_allocs
                      use_native ? Oxiscope::NativeAllocations.start! : ::GC.stat(:total_allocated_objects)
                    else
                      0
                    end
      gc_start = capture_allocs ? Oxiscope.read_gc_time_ms : 0
      yield
    ensure
      if capture_allocs
        alloc_delta = if use_native
                        Oxiscope::NativeAllocations.finish!(alloc_start)
                      else
                        [::GC.stat(:total_allocated_objects) - alloc_start, 0].max
                      end
        gc_time_ms = [Oxiscope.read_gc_time_ms - gc_start, 0].max
        Oxiscope.annotate_request_telemetry(
          allocations: alloc_delta,
          allocations_approximate: !use_native,
          gc_time_ms: gc_time_ms
        )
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
      orm_instantiation = name == "instantiation.active_record" || name.end_with?(" instantiation")
      view_span = name.start_with?("render_")
      http_client = span.respond_to?(:kind) && span.kind.to_s == "client" && (attrs.key?("http.request.method") || attrs.key?("url.full"))

      if db_span || orm_instantiation
        span.set_attribute("oxiscope.category", "db")
      elsif http_client
        span.set_attribute("oxiscope.category", "http")
      elsif view_span
        span.set_attribute("oxiscope.category", "view")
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

  SPLIT_PRIMARY_RATE_KEY = "_oxiscope.primary_sample_rate"
  SPLIT_OXISCOPE_RATE_KEY = "_oxiscope.oxiscope_sample_rate"
  MAX_SPLIT_DECISIONS = 8192

  @internal_roots = ["#{__dir__}/"].freeze
  @request_start_hooks = []
  @configure_hooks = []
  @split_decisions = {}
  @split_decisions_mutex = Mutex.new

  class << self
    def config
      @config ||= Configuration.new
    end

    def configure
      yield(config)
      @configure_hooks.each(&:call)
      config
    end

    def enabled?
      config.enabled == true
    end

    def native_allocations_enabled?
      config.native_allocations == true &&
        defined?(NativeAllocations) &&
        NativeAllocations.available?
    end

    def current_thread_allocations
      return nil unless native_allocations_enabled? && NativeAllocations.active?

      NativeAllocations.current
    end

    def read_gc_time_ms
      ::GC.stat(:time).to_i
    rescue StandardError
      0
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

    def on_configure(&block)
      return unless block

      @configure_hooks << block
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
      NativeAllocations.reset! if defined?(NativeAllocations) && NativeAllocations.respond_to?(:reset!)
      if !autoload?(:SentrySplitTransport) && const_defined?(:SentrySplitTransport, false)
        SentrySplitTransport.reset_stats!
      end
      @split_decisions_mutex.synchronize { @split_decisions.clear }
      @installed = false
      @config = Configuration.new
    end

    # Build a `Proc` suitable for `Sentry.init { |c| c.traces_sampler = ... }` that
    # samples at `max(primary, oxiscope)` while recording both effective rates so
    # `Oxiscope::SentrySplitTransport` keeps the primary Sentry DSN stream unchanged.
    def split_traces_sampler(primary:, oxiscope:)
      validate_sampler_spec!(primary, :primary)
      validate_sampler_spec!(oxiscope, :oxiscope)

      lambda do |sampling_context|
        p_rate = evaluate_trace_sampler(primary, sampling_context)
        return p_rate if !enabled? || config.dsn.to_s.strip.empty?

        o_rate = evaluate_trace_sampler(oxiscope, sampling_context)
        combined = p_rate >= o_rate ? p_rate : o_rate
        return 0.0 if combined <= 0.0

        bp_monitor = if defined?(::Sentry) && ::Sentry.respond_to?(:backpressure_monitor)
                       ::Sentry.backpressure_monitor
                     end
        bp_factor = bp_monitor ? bp_monitor.downsample_factor.to_i : 0
        scale = bp_factor.positive? ? (1.0 / (2**bp_factor)) : 1.0

        eff_p = (p_rate * scale).clamp(0.0, 1.0)
        eff_o = (o_rate * scale).clamp(0.0, 1.0)

        tx_ctx = sampling_context.is_a?(Hash) ? (sampling_context[:transaction_context] || sampling_context["transaction_context"]) : nil
        if tx_ctx.is_a?(Hash)
          data = tx_ctx[:data] || tx_ctx["data"]
          if data.is_a?(Hash) && !data.frozen?
            data[SPLIT_PRIMARY_RATE_KEY] = eff_p
            data[SPLIT_OXISCOPE_RATE_KEY] = eff_o
          end
          span_id = tx_ctx[:span_id] || tx_ctx["span_id"]
          record_split_decision(span_id, eff_p, eff_o) if span_id
        end

        combined
      end
    end

    def record_split_decision(span_id, primary_rate, oxiscope_rate)
      return if span_id.nil?

      key = span_id.to_s
      return if key.empty?

      @split_decisions_mutex.synchronize do
        @split_decisions.shift if @split_decisions.size >= MAX_SPLIT_DECISIONS && !@split_decisions.key?(key)
        @split_decisions[key] = [primary_rate.to_f, oxiscope_rate.to_f]
      end
    end

    def consume_split_decision(span_id)
      return nil if span_id.nil?

      key = span_id.to_s
      return nil if key.empty?

      @split_decisions_mutex.synchronize { @split_decisions.delete(key) }
    end

    def normalize_sample_rate(raw)
      return 1.0 if raw == true
      return 0.0 if raw == false || raw.nil?

      val = Float(raw)
      return 0.0 unless val.finite?

      val.clamp(0.0, 1.0)
    rescue ArgumentError, TypeError
      0.0
    end

    def validate_sampler_spec!(spec, name)
      return if spec.nil? || spec == true || spec == false || spec.is_a?(Numeric) || spec.respond_to?(:call)

      raise ArgumentError, "#{name} must be a Float/Numeric, Boolean, nil, or callable responding to #call"
    end

    def evaluate_trace_sampler(spec, sampling_context)
      raw = spec.respond_to?(:call) ? spec.call(sampling_context) : spec
      normalize_sample_rate(raw)
    rescue StandardError
      0.0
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

    def annotate_request_telemetry(
      allocations: nil,
      content_type: nil,
      allocations_approximate: false,
      gc_time_ms: nil,
      http_route: nil,
      handler: nil
    )
      return unless enabled?

      if (tx = sentry_recording_transaction)
        if !allocations.nil? && tx.respond_to?(:set_measurement)
          tx.set_measurement("oxiscope.allocations", allocations, "none")
          tx.set_measurement("oxiscope.gc_time_ms", gc_time_ms, "millisecond") if gc_time_ms
        end
        if tx.respond_to?(:set_data)
          unless allocations.nil?
            tx.set_data("oxiscope.allocations", allocations)
            tx.set_data("oxiscope.allocations_approximate", allocations_approximate)
            tx.set_data("oxiscope.gc_time_ms", gc_time_ms) if gc_time_ms
          end
          tx.set_data("http.response.content_type", content_type) if content_type
          if http_route && !(tx.respond_to?(:data) && tx.data.is_a?(Hash) && tx.data.key?("http.route"))
            tx.set_data("http.route", http_route)
          end
          if handler && !(tx.respond_to?(:data) && tx.data.is_a?(Hash) && tx.data.key?("oxiscope.handler"))
            tx.set_data("oxiscope.handler", handler)
          end
        end
      end

      if (span = otel_recording_span)
        unless allocations.nil?
          span.set_attribute("oxiscope.allocations", allocations)
          span.set_attribute("oxiscope.allocations_approximate", allocations_approximate)
          span.set_attribute("oxiscope.gc_time_ms", gc_time_ms) if gc_time_ms
        end
        span.set_attribute("http.response.content_type", content_type) if content_type
        span.set_attribute("http.route", http_route) if http_route
        span.set_attribute("oxiscope.handler", handler) if handler
      end
    end

    # Emit a canonical middleware span that Oxiscope's aggregate tree collapses cleanly.
    def trace_middleware(name, &block)
      return block.call unless enabled?

      run = lambda do
        if sentry_recording_transaction
          ::Sentry.with_child_span(op: "middleware.rack", description: name.to_s) do |sp|
            sp&.set_data("oxiscope.category", "mw")
            s0 = current_thread_allocations
            begin
              block.call
            ensure
              if s0 && sp && (s1 = current_thread_allocations)
                sp.set_data("oxiscope.allocations", [s1 - s0, 0].max)
              end
            end
          end
        else
          block.call
        end
      end

      if defined?(::OpenTelemetry::Trace) && otel_recording_span
        tracer = ::OpenTelemetry.tracer_provider.tracer("oxiscope", VERSION)
        tracer.in_span(name.to_s, attributes: { "oxiscope.category" => "mw" }) do |sp|
          s0 = current_thread_allocations
          begin
            run.call
          ensure
            if s0 && sp && sp.respond_to?(:set_attribute) && (s1 = current_thread_allocations)
              sp.set_attribute("oxiscope.allocations", [s1 - s0, 0].max)
            end
          end
        end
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
          s0 = current_thread_allocations
          begin
            block.call
          ensure
            if s0 && sp && (s1 = current_thread_allocations)
              sp.set_data("oxiscope.allocations", [s1 - s0, 0].max)
            end
          end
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
