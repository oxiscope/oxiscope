# frozen_string_literal: true

require "oxiscope"
require_relative "rails/version"

module Oxiscope
  module Rails
    Configuration = ::Oxiscope::Configuration
    RackMiddleware = ::Oxiscope::RackMiddleware
    SidekiqMiddleware = ::Oxiscope::SidekiqMiddleware
    OtelSpanProcessor = ::Oxiscope::OtelSpanProcessor
    Web = ::Oxiscope::Web

    class NotificationSubscriber
      STACK_KEY = :oxiscope_rails_notif_stack

      def initialize(&block)
        @handler = block
      end

      def start(name, id, _payload)
        tx = ::Oxiscope.sentry_recording_transaction
        return unless tx

        enclosing = if ::Sentry.respond_to?(:get_current_scope)
                      ::Sentry.get_current_scope&.get_span || tx
                    else
                      tx
                    end
        spans = tx.respond_to?(:span_recorder) ? tx.span_recorder&.spans : nil
        wall_start = ::Sentry.respond_to?(:utc_now) ? ::Sentry.utc_now.to_f : Time.now.utc.to_f

        stack = (Thread.current[STACK_KEY] ||= [])
        stack << {
          id: id,
          name: name,
          tx: tx,
          enclosing_span: enclosing,
          span_index: spans ? spans.length : 0,
          mono_start: Process.clock_gettime(Process::CLOCK_MONOTONIC),
          wall_start: wall_start,
          alloc_start: ::Oxiscope.current_thread_allocations,
          child_allocs: 0,
          child_mw_ms: 0.0
        }
      end

      def finish(name, id, payload)
        stack = Thread.current[STACK_KEY]
        frame = pop_matching_frame(stack, name, id)
        return unless frame

        dur_ms = [(Process.clock_gettime(Process::CLOCK_MONOTONIC) - frame[:mono_start]) * 1000.0, 0.0].max
        frame[:dur_ms] = dur_ms
        wall_end = frame[:wall_start] + (dur_ms / 1000.0)

        if name == "process_middleware.action_dispatch" && stack
          enclosing_mw = stack.reverse_each.find { |f| f[:name] == "process_middleware.action_dispatch" }
          enclosing_mw[:child_mw_ms] += dur_ms if enclosing_mw
        end

        a0 = frame[:alloc_start]
        a1 = a0 ? ::Oxiscope.current_thread_allocations : nil
        total_allocs = (a0 && a1) ? [a1 - a0, 0].max : nil
        self_allocs = total_allocs ? [total_allocs - frame[:child_allocs], 0].max : nil

        args = [name, frame[:wall_start], wall_end, id, payload]
        emitted = if @handler.arity == 3 || @handler.arity < 0
                    @handler.call(args, self_allocs, frame)
                  else
                    @handler.call(args, self_allocs)
                  end
        a2 = a1 ? ::Oxiscope.current_thread_allocations : nil
        handler_allocs = (a1 && a2) ? [a2 - a1, 0].max : 0

        if stack && (parent = stack.last)
          if emitted && total_allocs
            parent[:child_allocs] += total_allocs + handler_allocs
          else
            parent[:child_allocs] += frame[:child_allocs] + handler_allocs
          end
        end
      end

      private

      def pop_matching_frame(stack, name, id)
        return nil unless stack && !stack.empty?

        idx = stack.rindex { |f| f[:name] == name && f[:id] == id }
        idx ||= stack.rindex { |f| f[:name] == name }
        return nil unless idx

        stack.delete_at(idx)
      end
    end

    ::Oxiscope.register_internal_root(File.expand_path("..", __dir__))
    ::Oxiscope.on_request_start { Oxiscope::Rails.inject_rails_event_trace_context! }
    ::Oxiscope.on_configure { Oxiscope::Rails.sync_middleware_subscriber! }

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
          @sql_subscriber ||= NotificationSubscriber.new do |args, alloc_delta|
            handle_sql_notification(args, alloc_delta: alloc_delta)
          end
          @sql_subscription = subscribe_notification("sql.active_record", @sql_subscriber)

          if config.capture_partials
            sub = NotificationSubscriber.new { |args, alloc_delta, frame| handle_partial_notification(args, alloc_delta: alloc_delta, frame: frame) }
            subscribe_notification("render_partial.action_view", sub)
          end
          if config.capture_collections
            sub = NotificationSubscriber.new { |args, alloc_delta, frame| handle_collection_notification(args, alloc_delta: alloc_delta, frame: frame) }
            subscribe_notification("render_collection.action_view", sub)
          end
          if config.capture_layouts
            sub = NotificationSubscriber.new { |args, alloc_delta, frame| handle_layout_notification(args, alloc_delta: alloc_delta, frame: frame) }
            subscribe_notification("render_layout.action_view", sub)
          end
          if config.capture_partials || config.capture_collections || config.capture_layouts
            @template_subscriber ||= NotificationSubscriber.new { |_args, _alloc_delta, frame| handle_template_reparent(frame) }
            @template_subscription = subscribe_notification("render_template.action_view", @template_subscriber)
          end
          if config.capture_instantiation
            sub = NotificationSubscriber.new { |args, alloc_delta, frame| handle_instantiation_notification(args, alloc_delta: alloc_delta, frame: frame) }
            subscribe_notification("instantiation.active_record", sub)
          end
          install_middleware_subscriber! if config.capture_middleware
        end

        @installed = true
      end

      def install_middleware_subscriber!
        return false unless config.enabled && config.capture_middleware
        return false unless defined?(::ActiveSupport::Notifications)
        return true if @middleware_subscription

        @subscriptions ||= []
        sub = NotificationSubscriber.new do |args, alloc_delta, frame|
          handle_middleware_notification(args, alloc_delta: alloc_delta, frame: frame)
        end
        @middleware_subscription = subscribe_notification("process_middleware.action_dispatch", sub)
        true
      end

      def sync_middleware_subscriber!
        if config.enabled && config.capture_middleware
          install_middleware_subscriber!
        else
          if @middleware_subscription && defined?(::ActiveSupport::Notifications)
            ::ActiveSupport::Notifications.unsubscribe(@middleware_subscription)
            @subscriptions&.delete(@middleware_subscription)
          end
          @middleware_subscription = nil
          false
        end
      end

      def reset!
        if @subscriptions && defined?(::ActiveSupport::Notifications)
          @subscriptions.each { |sub| ::ActiveSupport::Notifications.unsubscribe(sub) }
        end
        Thread.current[NotificationSubscriber::STACK_KEY] = nil
        @subscriptions = []
        @sql_subscription = nil
        @sql_subscriber = nil
        @template_subscription = nil
        @template_subscriber = nil
        @middleware_subscription = nil
        @resubscribed_sql = false
        @resubscribed_template = false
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

      def subscribe_notification(event_name, subscriber)
        sub = ::ActiveSupport::Notifications.subscribe(event_name, subscriber)
        @subscriptions ||= []
        @subscriptions << sub
        sub
      end

      def resubscribe_at_tail!(iv_name, event_name, subscriber)
        return unless defined?(::ActiveSupport::Notifications) && subscriber

        old_sub = instance_variable_get(iv_name)
        if old_sub
          ::ActiveSupport::Notifications.unsubscribe(old_sub)
          @subscriptions&.delete(old_sub)
        end
        instance_variable_set(iv_name, subscribe_notification(event_name, subscriber))
      end

      def handle_sql_notification(args, alloc_delta: nil)
        return nil unless config.enabled && config.capture_sql_stacktrace

        tx = ::Oxiscope.sentry_recording_transaction
        spans = tx.respond_to?(:span_recorder) ? tx.span_recorder&.spans : nil
        return nil unless tx && spans

        payload = args.last
        return nil if payload.is_a?(Hash) && %w[SCHEMA TRANSACTION].include?(payload[:name].to_s)

        if args.length >= 3 && args[1].respond_to?(:to_f) && args[2].respond_to?(:to_f)
          dur_ms = (args[2].to_f - args[1].to_f) * 1000.0
          return nil if dur_ms < config.sql_stacktrace_threshold_ms.to_f
        end

        sql = payload.is_a?(Hash) ? payload[:sql].to_s : ""
        span = find_matching_sql_span(spans, sql)
        if span.nil?
          unless @resubscribed_sql
            @resubscribed_sql = true
            resubscribe_at_tail!(:@sql_subscription, "sql.active_record", @sql_subscriber)
          end
          return nil
        end

        frames = ::Oxiscope.extract_in_app_stack(skip: 2)
        return nil if frames.empty?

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
        span
      end

      def find_matching_sql_span(spans, sql)
        return nil unless spans

        spans.reverse_each.find do |s|
          next false unless s.respond_to?(:op) && s.op.to_s.start_with?("db.sql")

          cur_data = s.respond_to?(:data) && s.data.is_a?(Hash) ? s.data : {}
          next false if cur_data.key?("code.stacktrace")

          desc = s.respond_to?(:description) ? s.description.to_s : ""
          sql.empty? || desc.empty? || desc == sql
        end
      end

      def handle_partial_notification(args, alloc_delta: nil, frame: nil)
        return nil unless config.enabled && config.capture_partials

        payload = args.last.is_a?(Hash) ? args.last : {}
        dur_ms = event_duration_ms(args, frame)
        return nil if dur_ms < config.partial_threshold_ms.to_f

        desc = normalize_view_identifier(payload[:identifier])
        data = { "oxiscope.category" => "view" }
        data["layout"] = normalize_view_identifier(payload[:layout]) if payload[:layout]
        data["cache_hit"] = payload[:cache_hit].to_s unless payload[:cache_hit].nil?
        data["oxiscope.allocations"] = alloc_delta if alloc_delta

        record_child_span(
          op: "template.render_partial",
          description: desc,
          origin: "auto.template.oxiscope",
          args: args,
          frame: frame,
          data: data
        )
      end

      def handle_collection_notification(args, alloc_delta: nil, frame: nil)
        return nil unless config.enabled && config.capture_collections

        payload = args.last.is_a?(Hash) ? args.last : {}
        dur_ms = event_duration_ms(args, frame)
        return nil if dur_ms < config.collection_threshold_ms.to_f

        desc = normalize_view_identifier(payload[:identifier])
        data = {
          "oxiscope.category" => "view",
          "count" => payload[:count].to_i,
          "cache_hits" => payload[:cache_hits].to_i
        }
        data["layout"] = normalize_view_identifier(payload[:layout]) if payload[:layout]
        data["oxiscope.allocations"] = alloc_delta if alloc_delta

        record_child_span(
          op: "template.render_collection",
          description: desc,
          origin: "auto.template.oxiscope",
          args: args,
          frame: frame,
          data: data
        )
      end

      def handle_layout_notification(args, alloc_delta: nil, frame: nil)
        return nil unless config.enabled && config.capture_layouts

        payload = args.last.is_a?(Hash) ? args.last : {}
        dur_ms = event_duration_ms(args, frame)
        return nil if dur_ms < config.layout_threshold_ms.to_f

        desc = normalize_view_identifier(payload[:identifier])
        data = { "oxiscope.category" => "view" }
        data["oxiscope.allocations"] = alloc_delta if alloc_delta

        record_child_span(
          op: "template.render_layout",
          description: desc,
          origin: "auto.template.oxiscope",
          args: args,
          frame: frame,
          data: data
        )
      end

      def handle_instantiation_notification(args, alloc_delta: nil, frame: nil)
        return nil unless config.enabled && config.capture_instantiation

        payload = args.last
        return nil unless payload.is_a?(Hash) && payload[:record_count].to_i > 0

        dur_ms = event_duration_ms(args, frame)
        return nil if dur_ms < config.instantiation_threshold_ms.to_f

        record_count = payload[:record_count].to_i
        raw_class = payload[:class_name].to_s.strip
        class_name = raw_class.empty? ? "ActiveRecord" : raw_class

        data = {
          "oxiscope.category" => "db",
          "record_count" => record_count,
          "class_name" => class_name,
          "db.orm.record_count" => record_count
        }
        data["oxiscope.allocations"] = alloc_delta if alloc_delta

        record_child_span(
          op: "db.orm.instantiate",
          description: class_name,
          origin: "auto.db.oxiscope",
          args: args,
          frame: frame,
          data: data
        )
      end

      def handle_middleware_notification(args, alloc_delta: nil, frame: nil)
        return nil unless config.enabled && config.capture_middleware

        payload = args.last.is_a?(Hash) ? args.last : {}
        mw_name = payload[:middleware].to_s.strip
        return nil if mw_name.empty? || mw_name == "Oxiscope::RackMiddleware"

        dur_ms = event_duration_ms(args, frame)
        threshold = config.middleware_threshold_ms.to_f
        if threshold > 0.0
          tx = (frame && frame[:tx]) || ::Oxiscope.sentry_recording_transaction
          spans = tx.respond_to?(:span_recorder) ? tx.span_recorder&.spans : nil
          enclosing = frame ? frame[:enclosing_span] : tx
          enclosing_id = span_id_of(enclosing)
          downstream_ms = if frame && frame[:child_mw_ms].to_f > 0.0
                            frame[:child_mw_ms].to_f
                          else
                            direct_app_spans_ms(spans, frame ? frame[:span_index].to_i : 0, enclosing_id)
                          end
          own_dur_ms = [dur_ms - downstream_ms, 0.0].max
          return nil if own_dur_ms < threshold
        end

        data = { "oxiscope.category" => "mw" }
        data["oxiscope.allocations"] = alloc_delta if alloc_delta

        record_child_span(
          op: "middleware.rack",
          description: mw_name,
          origin: "auto.http.oxiscope",
          args: args,
          frame: frame,
          data: data
        )
      end

      def handle_template_reparent(frame)
        return nil unless frame && config.enabled

        tx = frame[:tx]
        return nil unless tx && tx == ::Oxiscope.sentry_recording_transaction

        spans = tx.respond_to?(:span_recorder) ? tx.span_recorder&.spans : nil
        return nil unless spans && !spans.empty?

        start_idx = frame[:span_index].to_i
        return nil if start_idx >= spans.length

        enclosing_id = span_id_of(frame[:enclosing_span] || tx)
        template_span = spans[start_idx..].reverse_each.find do |s|
          s != tx &&
            s.respond_to?(:op) &&
            s.op.to_s.start_with?("template.render_template") &&
            span_parent_id(s) == enclosing_id
        end

        if template_span.nil?
          unless @resubscribed_template
            @resubscribed_template = true
            resubscribe_at_tail!(:@template_subscription, "render_template.action_view", @template_subscriber)
          end
          return nil
        end

        template_id = span_id_of(template_span)
        return nil unless template_id

        (start_idx...spans.length).each do |i|
          s = spans[i]
          next if s.equal?(tx) || s.equal?(template_span)
          next unless span_parent_id(s) == enclosing_id

          assign_span_parent_id(s, template_id)
        end
        template_span
      end

      def record_child_span(op:, description:, origin:, args:, frame:, data:)
        tx = (frame && frame[:tx]) || ::Oxiscope.sentry_recording_transaction
        return nil unless tx && tx == ::Oxiscope.sentry_recording_transaction

        enclosing = (frame && frame[:enclosing_span]) || tx
        return nil unless enclosing.respond_to?(:start_child)

        spans = tx.respond_to?(:span_recorder) ? tx.span_recorder&.spans : nil
        return nil unless spans

        start_index = frame ? frame[:span_index].to_i : spans.length
        end_index = spans.length
        enclosing_id = span_id_of(enclosing)

        start_ts = args[1].to_f
        end_ts = [args[2].to_f, start_ts].max
        child = enclosing.start_child(
          op: op,
          description: description,
          start_timestamp: start_ts,
          timestamp: end_ts,
          origin: origin
        )
        return nil unless child
        # Bail out if SpanRecorder dropped the child due to its max_length cap.
        return nil unless spans.length > end_index && spans.last.equal?(child)

        data.each { |k, v| child.set_data(k, v) } if child.respond_to?(:set_data)

        child_id = span_id_of(child)
        if child_id && enclosing_id && start_index < end_index
          (start_index...end_index).each do |i|
            s = spans[i]
            next if s.equal?(tx) || s.equal?(child)
            next unless span_parent_id(s) == enclosing_id

            assign_span_parent_id(s, child_id)
          end
        end

        child
      end

      def event_duration_ms(args, frame = nil)
        return frame[:dur_ms].to_f if frame && frame.key?(:dur_ms)
        return 0.0 unless args.length >= 3 && args[1].respond_to?(:to_f) && args[2].respond_to?(:to_f)

        [(args[2].to_f - args[1].to_f) * 1000.0, 0.0].max
      end

      def direct_app_spans_ms(spans, start_index, enclosing_id)
        return 0.0 unless spans && start_index < spans.length

        sum_ms = 0.0
        (start_index...spans.length).each do |i|
          s = spans[i]
          next unless span_parent_id(s) == enclosing_id

          op = s.respond_to?(:op) ? s.op.to_s : ""
          next unless op.start_with?("view.process_action") || op.start_with?("controller.") || op.start_with?("graphql.execute")

          if s.respond_to?(:start_timestamp) && s.respond_to?(:timestamp) && s.start_timestamp && s.timestamp
            sum_ms += [(s.timestamp.to_f - s.start_timestamp.to_f) * 1000.0, 0.0].max
          end
        end
        sum_ms
      end

      def span_id_of(span)
        span.respond_to?(:span_id) ? span.span_id : nil
      end

      def span_parent_id(span)
        span.respond_to?(:parent_span_id) ? span.parent_span_id : nil
      end

      def assign_span_parent_id(span, parent_id)
        if span.respond_to?(:parent_span_id=)
          span.parent_span_id = parent_id
        else
          span.instance_variable_set(:@parent_span_id, parent_id)
        end
      end

      def normalize_view_identifier(raw)
        str = raw.to_s.strip
        return "unknown" if str.empty?

        root = config.app_root.to_s
        unless root.empty?
          prefix = root.end_with?("/") ? root : "#{root}/"
          return str.delete_prefix(prefix) if str.start_with?(prefix)
        end

        if (idx = str.index("/app/views/"))
          return str[(idx + 1)..]
        end

        str
      end
    end

    if defined?(::Rails::Railtie)
      class Railtie < ::Rails::Railtie
        initializer "oxiscope_rails.middleware", before: :build_middleware_stack do |app|
          if ::Oxiscope.enabled?
            app_root = app.root.to_s
            ::Oxiscope.config.app_root ||= app_root unless app_root.empty?
            app.config.middleware.use ::Oxiscope::RackMiddleware
            Oxiscope::Rails.sync_middleware_subscriber!
          end
        end

        initializer "oxiscope_rails.defer_install" do |app|
          app.config.after_initialize do |initialized_app|
            Oxiscope::Rails.install!(app_root: initialized_app.root.to_s) if ::Oxiscope.enabled?
          end
        end
      end
    end
  end
end
