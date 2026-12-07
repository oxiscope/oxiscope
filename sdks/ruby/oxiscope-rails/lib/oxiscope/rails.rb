# frozen_string_literal: true

require "oxiscope"
require_relative "rails/version"

module Oxiscope
  module Rails
    Configuration = ::Oxiscope::Configuration
    RackMiddleware = ::Oxiscope::RackMiddleware
    SidekiqMiddleware = ::Oxiscope::SidekiqMiddleware
    OtelSpanProcessor = ::Oxiscope::OtelSpanProcessor

    class NotificationSubscriber
      STACK_KEY = :oxiscope_rails_notif_stack

      def initialize(&block)
        @handler = block
      end

      def start(_name, _id, _payload)
        stack = (Thread.current[STACK_KEY] ||= [])
        stack << [Process.clock_gettime(Process::CLOCK_MONOTONIC), ::Oxiscope.current_thread_allocations]
      end

      def finish(name, id, payload)
        stack = Thread.current[STACK_KEY]
        t0, a0 = stack&.pop
        t1 = Process.clock_gettime(Process::CLOCK_MONOTONIC)
        a1 = a0 ? ::Oxiscope.current_thread_allocations : nil
        alloc_delta = (a0 && a1) ? [a1 - a0, 0].max : nil
        @handler.call([name, t0 || t1, t1, id, payload], alloc_delta)
      end
    end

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
        return false unless config.enabled
        return false if @installed

        if defined?(::ActiveSupport::Notifications)
          @subscriptions ||= []
          @sql_subscriber = NotificationSubscriber.new do |args, alloc_delta|
            handle_sql_notification(args, alloc_delta: alloc_delta)
          end
          @sql_subscription = ::ActiveSupport::Notifications.subscribe("sql.active_record", @sql_subscriber)
          @subscriptions << @sql_subscription
          if config.capture_instantiation
            inst_subscriber = NotificationSubscriber.new do |args, alloc_delta|
              handle_instantiation_notification(args, alloc_delta: alloc_delta)
            end
            @subscriptions << ::ActiveSupport::Notifications.subscribe("instantiation.active_record", inst_subscriber)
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

      def annotate_request_telemetry(allocations: nil, content_type: nil, **kwargs)
        ::Oxiscope.annotate_request_telemetry(allocations: allocations, content_type: content_type, **kwargs)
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

      def handle_sql_notification(args, alloc_delta: nil)
        return unless config.enabled && config.capture_sql_stacktrace

        tx = ::Oxiscope.sentry_recording_transaction
        spans = tx.respond_to?(:span_recorder) ? tx.span_recorder&.spans : nil
        return unless tx && spans

        payload = args.last
        return if payload.is_a?(Hash) && %w[SCHEMA TRANSACTION].include?(payload[:name].to_s)

        if args.length >= 3 && args[1].respond_to?(:to_f) && args[2].respond_to?(:to_f)
          dur_ms = (args[2].to_f - args[1].to_f) * 1000.0
          return if dur_ms < config.sql_stacktrace_threshold_ms.to_f
        end

        sql = payload.is_a?(Hash) ? payload[:sql].to_s : ""
        span = find_matching_sql_span(spans, sql)
        if span.nil?
          resubscribe_sql_at_tail! unless @resubscribed_sql
          return
        end

        frames = ::Oxiscope.extract_in_app_stack(skip: 2)
        return if frames.empty?

        span.data ||= {} if span.respond_to?(:data=) && span.data.nil?
        span.set_data("call_stack", frames)
        span.set_data("code.stacktrace", frames.join("\n"))
        span.set_data("oxiscope.category", "db")
        span.set_data("oxiscope.allocations", alloc_delta) if alloc_delta
        if (top = ::Oxiscope.parse_top_frame(frames.first))
          cur_data = span.respond_to?(:data) && span.data.is_a?(Hash) ? span.data : {}
          span.set_data("code.filepath", top[0]) unless cur_data["code.filepath"]
          span.set_data("code.lineno", top[1]) if top[1] && !cur_data["code.lineno"]
          span.set_data("code.function", top[2]) if top[2] && !cur_data["code.function"]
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
        subscriber = @sql_subscriber || NotificationSubscriber.new { |args, alloc_delta| handle_sql_notification(args, alloc_delta: alloc_delta) }
        @sql_subscription = ::ActiveSupport::Notifications.subscribe("sql.active_record", subscriber)
        @subscriptions ||= []
        @subscriptions << @sql_subscription
      end

      def handle_instantiation_notification(args, alloc_delta: nil)
        return unless config.enabled && config.capture_instantiation

        payload = args.last
        return unless payload.is_a?(Hash) && payload[:record_count].to_i > 0

        if (tx = ::Oxiscope.sentry_recording_transaction)
          spans = tx.respond_to?(:span_recorder) ? tx.span_recorder&.spans : nil
          span = spans&.reverse_each&.find { |s| s.op.to_s == "instantiation.active_record" }
          span&.set_data("oxiscope.category", "db")
          span&.set_data("db.orm.record_count", payload[:record_count].to_i)
          span&.set_data("oxiscope.allocations", alloc_delta) if alloc_delta
        end
      end
    end

    if defined?(::Rails::Railtie)
      class Railtie < ::Rails::Railtie
        initializer "oxiscope_rails.middleware", before: :build_middleware_stack do |app|
          if ::Oxiscope.enabled?
            ::Oxiscope.configure { |c| c.app_root ||= app.root.to_s }
            app.config.middleware.use ::Oxiscope::RackMiddleware
          end
        end

        initializer "oxiscope_rails.defer_install", after: :load_config_initializers do |app|
          app.config.after_initialize do |initialized_app|
            Oxiscope::Rails.install!(app_root: initialized_app.root.to_s) if ::Oxiscope.enabled?
          end
        end
      end
    end
  end
end
