# frozen_string_literal: true

module Oxiscope
  # Optional sentry-ruby HTTPTransport subclass that splits telemetry safely:
  # - `transaction`, `profile`, and `span` items are routed to `Oxiscope.config.dsn`
  #   with best-effort error isolation so Oxiscope failures never disturb primary sends.
  # - Error `event`, `session`, `check_in`, `attachment`, `log`, and `client_report` items
  #   keep flowing to Sentry's primary `config.dsn` untouched.
  # - Optional `upstream_traces_sample_rate` thins transactions forwarded to primary DSN and
  #   rewrites `trace.sample_rate` so Sentry extrapolation stays accurate.
  class SentrySplitTransport < ::Sentry::HTTPTransport
    APM_ITEM_TYPES = %w[transaction profile span].freeze

    class OxiscopeTransportConfig
      attr_reader :dsn, :sdk_logger, :transport, :send_client_reports

      def initialize(base_config, oxiscope_dsn)
        @dsn = oxiscope_dsn
        @sdk_logger = base_config.sdk_logger
        @transport = base_config.transport
        @send_client_reports = false
      end
    end

    @stats_mutex = Mutex.new
    @stats = {
      sent: 0,
      failed: 0,
      dropped: 0,
      upstream_forwarded_transactions: 0,
      upstream_dropped_transactions: 0,
      last_error: nil
    }

    class << self
      def stats
        @stats_mutex.synchronize { @stats.dup }
      end

      def reset_stats!
        @stats_mutex.synchronize do
          @stats = {
            sent: 0,
            failed: 0,
            dropped: 0,
            upstream_forwarded_transactions: 0,
            upstream_dropped_transactions: 0,
            last_error: nil
          }
        end
      end

      def record_stat(key, delta = 1)
        @stats_mutex.synchronize { @stats[key] = @stats.fetch(key, 0) + delta }
      end

      def record_failure(error_message)
        @stats_mutex.synchronize do
          @stats[:failed] += 1
          @stats[:dropped] += 1
          @stats[:last_error] = error_message
        end
      end
    end

    def initialize(configuration)
      super
      @base_configuration = configuration
      @oxiscope_dsn_str = nil
      @oxiscope_dsn = nil
      @oxiscope_transport = nil
      ensure_oxiscope_transport!
    end

    def send_envelope(envelope)
      ensure_oxiscope_transport!
      unless Oxiscope.enabled? && @oxiscope_transport
        return super
      end

      apm_items = []
      other_items = []
      envelope.items.each do |item|
        if APM_ITEM_TYPES.include?(item.type)
          apm_items << item
        else
          other_items << item
        end
      end

      oxiscope_items = if Oxiscope.config.mirror_errors
                         apm_items + other_items.select { |item| item.type == "event" }
                       else
                         apm_items
                       end

      send_to_oxiscope(envelope, oxiscope_items) unless oxiscope_items.empty?

      keep_upstream_apm, rewritten_trace = decide_upstream_apm(envelope, apm_items)
      if apm_items.any? { |i| i.type == "transaction" }
        if keep_upstream_apm
          self.class.record_stat(:upstream_forwarded_transactions)
        else
          self.class.record_stat(:upstream_dropped_transactions)
        end
      end

      primary_items = keep_upstream_apm ? (other_items + apm_items) : other_items
      return if primary_items.empty?

      primary_headers = dup_headers(envelope.headers)
      if rewritten_trace
        if primary_headers.key?(:trace)
          primary_headers[:trace] = rewritten_trace
        elsif primary_headers.key?("trace")
          primary_headers["trace"] = rewritten_trace
        end
      end

      primary_env = build_envelope(primary_headers, primary_items)
      super(primary_env)
    end

    private

    def parse_oxiscope_dsn(raw)
      dsn = ::Sentry::DSN.new(raw)
      dsn.valid? ? dsn : nil
    rescue StandardError
      nil
    end

    def ensure_oxiscope_transport!
      raw = Oxiscope.config.dsn.to_s.strip
      return if raw == @oxiscope_dsn_str && (@oxiscope_transport || raw.empty?)

      @oxiscope_dsn_str = raw
      @oxiscope_dsn = raw.empty? ? nil : parse_oxiscope_dsn(raw)
      @oxiscope_transport = if @oxiscope_dsn
                              ::Sentry::HTTPTransport.new(OxiscopeTransportConfig.new(@base_configuration, @oxiscope_dsn))
                            end
    end

    def send_to_oxiscope(envelope, items)
      headers = dup_headers(envelope.headers)
      if headers.key?("dsn")
        headers["dsn"] = @oxiscope_dsn.to_s
      else
        headers[:dsn] = @oxiscope_dsn.to_s
      end
      trace = headers[:trace] || headers["trace"]
      if trace.is_a?(Hash)
        trace_copy = trace.dup
        if trace_copy.key?(:public_key)
          trace_copy[:public_key] = @oxiscope_dsn.public_key
        else
          trace_copy["public_key"] = @oxiscope_dsn.public_key
        end
        headers[headers.key?("trace") ? "trace" : :trace] = trace_copy
      end

      @oxiscope_transport.send_envelope(build_envelope(headers, items))
      self.class.record_stat(:sent)
    rescue StandardError => e
      self.class.record_failure(e.message)
      log_debug("[Oxiscope::SentrySplitTransport] Oxiscope delivery dropped: #{e.class}: #{e.message}")
    end

    def decide_upstream_apm(envelope, apm_items)
      return [false, nil] if apm_items.empty?

      raw_rate = Oxiscope.config.upstream_traces_sample_rate
      target_rate = raw_rate.respond_to?(:call) ? raw_rate.call(envelope.headers).to_f : raw_rate.to_f
      target_rate = target_rate.clamp(0.0, 1.0)
      return [false, nil] if target_rate <= 0.0

      trace = envelope.headers[:trace] || envelope.headers["trace"]
      return [target_rate >= 1.0 || Kernel.rand < target_rate, nil] unless trace.is_a?(Hash)

      sdk_rate_raw = trace["sample_rate"] || trace[:sample_rate]
      sdk_rate = sdk_rate_raw ? sdk_rate_raw.to_f : 1.0
      sdk_rate = 1.0 if sdk_rate <= 0.0

      effective_rate = [target_rate, sdk_rate].min
      sample_rand_raw = trace["sample_rand"] || trace[:sample_rand]
      keep = if sample_rand_raw
               sample_rand_raw.to_f < effective_rate
             elsif sdk_rate >= 1.0
               Kernel.rand < effective_rate
             else
               Kernel.rand < (effective_rate / sdk_rate)
             end
      return [false, nil] unless keep

      rewritten = trace.dup
      if rewritten.key?(:sample_rate)
        rewritten[:sample_rate] = effective_rate.to_s
      else
        rewritten["sample_rate"] = effective_rate.to_s
      end
      [true, rewritten]
    end

    def dup_headers(headers)
      return {} unless headers.is_a?(Hash)

      headers.dup
    end

    def build_envelope(headers, items)
      env = ::Sentry::Envelope.new(headers)
      env.items.concat(items)
      env
    end
  end
end
