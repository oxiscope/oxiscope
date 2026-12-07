# frozen_string_literal: true

require "json"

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

    # Lazy String/Symbol-indifferent Hash wrapper so user callables can inspect
    # `headers` and `transaction` via either String (`dig("contexts", "trace", "op")`)
    # or Symbol (`dig(:contexts, :trace, :op)`) keys without deep-copying spans arrays.
    class IndifferentHash < Hash
      RAW_GET = Hash.instance_method(:[])
      RAW_KEY = Hash.instance_method(:key?)

      def self.wrap(value)
        return value if value.is_a?(IndifferentHash)
        return new(value) if value.is_a?(Hash)

        value
      end

      def initialize(source = nil)
        super()
        replace(source) if source.is_a?(Hash)
      end

      def [](key)
        val = fetch_raw(key) { return nil }
        self.class.wrap(val)
      end

      def fetch(key, *args, &block)
        raise ArgumentError, "wrong number of arguments (given #{args.length + 1}, expected 1..2)" if args.length > 1

        val = fetch_raw(key) do
          return yield(key) if block
          return args.first unless args.empty?

          raise KeyError.new("key not found: #{key.inspect}", receiver: self, key: key)
        end
        self.class.wrap(val)
      end

      def key?(key)
        RAW_KEY.bind_call(self, key) || (
          alt = alternate_key(key)
          !alt.nil? && RAW_KEY.bind_call(self, alt)
        )
      end
      alias include? key?
      alias has_key? key?
      alias member? key?

      def dig(key, *rest)
        dig_value(self[key], rest)
      end

      private

      def fetch_raw(key)
        return RAW_GET.bind_call(self, key) if RAW_KEY.bind_call(self, key)

        alt = alternate_key(key)
        return RAW_GET.bind_call(self, alt) if !alt.nil? && RAW_KEY.bind_call(self, alt)

        yield
      end

      def dig_value(val, rest)
        return val if rest.empty? || val.nil?

        if val.is_a?(Hash)
          return self.class.wrap(val).dig(*rest)
        elsif val.is_a?(Array)
          nxt, *more = rest
          raise TypeError, "no implicit conversion of #{nxt.class} into Integer" unless nxt.is_a?(Integer)

          return dig_value(self.class.wrap(val[nxt]), more)
        end

        raise TypeError, "#{val.class} does not have #dig method" unless val.respond_to?(:dig)

        val.dig(*rest)
      end

      def alternate_key(key)
        case key
        when String then key.to_sym
        when Symbol then key.to_s
        end
      end
    end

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
      tx_item = envelope.items.find { |item| item.type == "transaction" }
      tx_payload = extract_transaction_payload(tx_item)
      split_decision = extract_and_strip_split_decision!(tx_item, tx_payload)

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

      if split_decision
        eff_primary, eff_oxiscope = split_decision
        keep_oxiscope_apm, oxi_rewritten_trace = decide_leg_sample(
          envelope, apm_items, eff_oxiscope, clamp_to_sdk_rate: false
        )
        oxiscope_apm = keep_oxiscope_apm ? apm_items : []
        oxiscope_items = if Oxiscope.config.mirror_errors
                           oxiscope_apm + other_items.select { |item| item.type == "event" }
                         else
                           oxiscope_apm
                         end
        unless oxiscope_items.empty?
          send_to_oxiscope(envelope, oxiscope_items, rewritten_trace: oxi_rewritten_trace)
        end

        keep_upstream_apm, rewritten_trace = decide_leg_sample(
          envelope, apm_items, eff_primary, clamp_to_sdk_rate: false
        )
      else
        oxiscope_items = if Oxiscope.config.mirror_errors
                           apm_items + other_items.select { |item| item.type == "event" }
                         else
                           apm_items
                         end
        send_to_oxiscope(envelope, oxiscope_items) unless oxiscope_items.empty?

        keep_upstream_apm, rewritten_trace = decide_upstream_apm(envelope, apm_items, tx_payload)
      end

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

    def send_to_oxiscope(envelope, items, rewritten_trace: nil)
      headers = dup_headers(envelope.headers)
      if headers.key?("dsn")
        headers["dsn"] = @oxiscope_dsn.to_s
      else
        headers[:dsn] = @oxiscope_dsn.to_s
      end
      trace = rewritten_trace || headers[:trace] || headers["trace"]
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

    def decide_upstream_apm(envelope, apm_items, tx_payload)
      return [false, nil] if apm_items.empty?

      raw_rate = Oxiscope.config.upstream_traces_sample_rate
      evaluated = if raw_rate.respond_to?(:call)
                    invoke_rate_callable(raw_rate, envelope.headers, tx_payload)
                  else
                    raw_rate
                  end
      target_rate = Oxiscope.normalize_sample_rate(evaluated)
      decide_leg_sample(envelope, apm_items, target_rate, clamp_to_sdk_rate: true)
    end

    def decide_leg_sample(envelope, apm_items, raw_target_rate, clamp_to_sdk_rate:)
      return [false, nil] if apm_items.empty?

      target_rate = Oxiscope.normalize_sample_rate(raw_target_rate)
      return [false, nil] if target_rate <= 0.0

      trace = envelope.headers[:trace] || envelope.headers["trace"]
      return [target_rate >= 1.0 || Kernel.rand < target_rate, nil] unless trace.is_a?(Hash)

      sdk_rate_raw = trace["sample_rate"] || trace[:sample_rate]
      sdk_rate = sdk_rate_raw ? sdk_rate_raw.to_f : 1.0
      sdk_rate = 1.0 if sdk_rate <= 0.0

      effective_rate = clamp_to_sdk_rate ? [target_rate, sdk_rate].min : target_rate
      sample_rand_raw = trace["sample_rand"] || trace[:sample_rand]
      keep = if sample_rand_raw
               sample_rand_raw.to_f < effective_rate
             elsif !clamp_to_sdk_rate || sdk_rate >= 1.0
               Kernel.rand < effective_rate
             else
               Kernel.rand < (effective_rate / sdk_rate)
             end
      return [false, nil] unless keep

      rewritten = trace.dup
      formatted_rate = format_sample_rate(effective_rate)
      if rewritten.key?(:sample_rate)
        rewritten[:sample_rate] = formatted_rate
      else
        rewritten["sample_rate"] = formatted_rate
      end
      [true, rewritten]
    end

    def invoke_rate_callable(callable, headers, tx_payload)
      callable_obj = callable.is_a?(Proc) ? callable : callable.method(:call)
      arity = callable_obj.arity
      indifferent_headers = IndifferentHash.wrap(headers.is_a?(Hash) ? headers : {})
      if arity == 0
        callable.call
      elsif arity == 1
        callable.call(indifferent_headers)
      else
        indifferent_tx = IndifferentHash.wrap(tx_payload.is_a?(Hash) ? tx_payload : {})
        callable.call(indifferent_headers, indifferent_tx)
      end
    end

    def extract_transaction_payload(tx_item)
      return nil unless tx_item && tx_item.respond_to?(:payload)

      payload = tx_item.payload
      return payload if payload.is_a?(Hash)
      return nil unless payload.is_a?(String) && payload.lstrip.start_with?("{")

      JSON.parse(payload)
    rescue JSON::ParserError
      nil
    end

    def extract_and_strip_split_decision!(tx_item, tx_payload)
      return nil unless tx_payload.is_a?(Hash)

      contexts = tx_payload[:contexts] || tx_payload["contexts"]
      trace = contexts.is_a?(Hash) ? (contexts[:trace] || contexts["trace"]) : nil
      data = trace.is_a?(Hash) ? (trace[:data] || trace["data"]) : nil

      p_raw = nil
      o_raw = nil
      if data.is_a?(Hash)
        p_raw = delete_indifferent_key!(data, Oxiscope::SPLIT_PRIMARY_RATE_KEY)
        o_raw = delete_indifferent_key!(data, Oxiscope::SPLIT_OXISCOPE_RATE_KEY)
        if (!p_raw.nil? || !o_raw.nil?) && tx_item.payload.is_a?(String)
          tx_item.instance_variable_set(:@payload, JSON.generate(tx_payload))
        end
      end

      span_id = trace.is_a?(Hash) ? (trace[:span_id] || trace["span_id"]) : nil
      fallback = Oxiscope.consume_split_decision(span_id)

      if !p_raw.nil? && !o_raw.nil?
        [p_raw.to_f, o_raw.to_f]
      else
        fallback
      end
    end

    def delete_indifferent_key!(hash, str_key)
      return nil if hash.frozen?

      sym_key = str_key.to_sym
      has_str = hash.key?(str_key)
      has_sym = hash.key?(sym_key)
      val = has_str ? hash[str_key] : (has_sym ? hash[sym_key] : nil)
      hash.delete(str_key) if has_str
      hash.delete(sym_key) if has_sym
      val
    end

    def format_sample_rate(rate)
      return rate.to_s if rate == 0.0 || rate >= 0.0001

      format("%.12f", rate).sub(/0+\z/, "").sub(/\.\z/, ".0")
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
