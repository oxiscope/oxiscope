# frozen_string_literal: true

require "oxiscope"
require_relative "rails/version"

module Oxiscope
  module Rails
    Configuration = ::Oxiscope::Configuration
    RackMiddleware = ::Oxiscope::RackMiddleware
    SidekiqMiddleware = ::Oxiscope::SidekiqMiddleware
    OtelSpanProcessor = ::Oxiscope::OtelSpanProcessor

    ::Oxiscope.register_internal_root(File.expand_path("..", __dir__))
    ::Oxiscope.on_request_start { Oxiscope::Rails.inject_rails_event_trace_context! }

    class << self
      def config
        ::Oxiscope.config
      end

      def configure(&block)
        ::Oxiscope.configure(&block)
      end

      def install!(app_root: nil)
        ::Oxiscope.install!(app_root: app_root)
        return false if @installed

        if defined?(::ActiveSupport::Notifications)
          @subscriptions ||= []
          @sql_subscription = ::ActiveSupport::Notifications.subscribe("sql.active_record") do |*args|
            handle_sql_notification(args)
          end
          @subscriptions << @sql_subscription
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
        @sql_subscription = nil
        @resubscribed_sql = false
        @installed = false
        ::Oxiscope.reset!
      end

      def inject_rails_event_trace_context!
        return unless defined?(::Rails) && ::Rails.respond_to?(:event) && ::Rails.event.respond_to?(:set_context)

        trace_id = ::Oxiscope.active_trace_id
        ::Rails.event.set_context(trace_id: trace_id) if trace_id && !trace_id.to_s.empty?
      end

      def installed?
        @installed == true
      end

      def extract_in_app_stack(skip: 2)
        ::Oxiscope.extract_in_app_stack(skip: skip + 1)
      end

      def annotate_request_telemetry(allocations:, content_type: nil)
        ::Oxiscope.annotate_request_telemetry(allocations: allocations, content_type: content_type)
      end

      def trace_middleware(name, &block)
        ::Oxiscope.trace_middleware(name, &block)
      end

      def trace_graphql(operation_name: nil, document: nil, &block)
        ::Oxiscope.trace_graphql(operation_name: operation_name, document: document, &block)
      end

      def apply_stack_to_otel_span(span, frames)
        ::Oxiscope.apply_stack_to_otel_span(span, frames)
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

        frames = ::Oxiscope.extract_in_app_stack(skip: 2)
        return if frames.empty?

        sql = payload.is_a?(Hash) ? payload[:sql].to_s : ""

        if defined?(::Sentry)
          tx = ::Sentry.get_current_scope&.get_transaction
          spans = tx&.span_recorder&.spans
          span = find_matching_sql_span(spans, sql)
          if span.nil? && tx && !@resubscribed_sql
            resubscribe_sql_at_tail!
          elsif span
            span.data ||= {} if span.respond_to?(:data=) && span.data.nil?
            span.set_data("call_stack", frames)
            span.set_data("code.stacktrace", frames.join("\n"))
            span.set_data("oxiscope.category", "db")
            if (top = ::Oxiscope.parse_top_frame(frames.first))
              cur_data = span.respond_to?(:data) && span.data.is_a?(Hash) ? span.data : {}
              span.set_data("code.filepath", top[0]) unless cur_data["code.filepath"]
              span.set_data("code.lineno", top[1]) if top[1] && !cur_data["code.lineno"]
              span.set_data("code.function", top[2]) if top[2] && !cur_data["code.function"]
            end
          end
        end

        if defined?(::OpenTelemetry::Trace)
          span = ::OpenTelemetry::Trace.current_span
          if span&.respond_to?(:recording?) && span.recording?
            ::Oxiscope.apply_stack_to_otel_span(span, frames)
            span.set_attribute("oxiscope.category", "db")
          end
        end
      end

      def find_matching_sql_span(spans, sql)
        return nil unless spans

        spans.reverse_each.find do |s|
          next false unless s.op.to_s.start_with?("db.sql")

          cur_data = s.respond_to?(:data) && s.data.is_a?(Hash) ? s.data : {}
          next false if cur_data.key?("code.stacktrace")

          desc = s.respond_to?(:description) ? s.description.to_s : ""
          sql.empty? || desc.empty? || desc == sql
        end
      end

      def resubscribe_sql_at_tail!
        return unless defined?(::ActiveSupport::Notifications)

        @resubscribed_sql = true
        if @sql_subscription
          ::ActiveSupport::Notifications.unsubscribe(@sql_subscription)
          @subscriptions&.delete(@sql_subscription)
        end
        @sql_subscription = ::ActiveSupport::Notifications.subscribe("sql.active_record") do |*args|
          handle_sql_notification(args)
        end
        @subscriptions ||= []
        @subscriptions << @sql_subscription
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
    end

    if defined?(::Rails::Railtie)
      class Railtie < ::Rails::Railtie
        initializer "oxiscope_rails.middleware", before: :build_middleware_stack do |app|
          ::Oxiscope.configure { |c| c.app_root ||= app.root.to_s }
          app.config.middleware.use ::Oxiscope::RackMiddleware
        end

        initializer "oxiscope_rails.defer_install", after: :load_config_initializers do |app|
          app.config.after_initialize do |initialized_app|
            Oxiscope::Rails.install!(app_root: initialized_app.root.to_s)
          end
        end
      end
    end
  end
end
