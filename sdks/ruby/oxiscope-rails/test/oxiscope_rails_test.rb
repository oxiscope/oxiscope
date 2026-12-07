# frozen_string_literal: true

require "minitest/autorun"
require "securerandom"
require "oxiscope-rails"

class OxiscopeRailsTest < Minitest::Test
  class FakeSentrySpan
    attr_accessor :op, :data, :description, :span_id, :parent_span_id, :start_timestamp, :timestamp, :origin, :span_recorder

    def initialize(op:, description: nil, data: nil, span_id: nil, parent_span_id: nil, start_timestamp: nil, timestamp: nil, origin: "manual", span_recorder: nil)
      @op = op
      @description = description
      @data = data || {}
      @span_id = span_id || SecureRandom.hex(8)
      @parent_span_id = parent_span_id
      @start_timestamp = start_timestamp || Time.now.utc.to_f
      @timestamp = timestamp
      @origin = origin
      @span_recorder = span_recorder
    end

    def set_data(k, v)
      @data ||= {}
      @data[k] = v
    end

    def finish(end_timestamp: nil)
      @timestamp = end_timestamp || @timestamp || Time.now.utc.to_f
      self
    end

    def start_child(**attrs)
      child = FakeSentrySpan.new(
        op: attrs[:op],
        description: attrs[:description],
        start_timestamp: attrs[:start_timestamp],
        timestamp: attrs[:timestamp],
        origin: attrs[:origin] || "manual",
        parent_span_id: @span_id,
        span_recorder: @span_recorder
      )
      @span_recorder&.add(child)
      child
    end
  end

  class FakeRecorder
    attr_reader :spans, :max_length

    def initialize(spans = [], max_length: 1000)
      @spans = spans
      @max_length = max_length
    end

    def add(span)
      @spans << span if @spans.length < @max_length
    end
  end

  FakeSentryTx = Struct.new(:measurements, :data, :span_recorder, :trace_id, :span_id, :op) do
    def initialize(measurements = {}, data = {}, span_recorder = FakeRecorder.new, trace_id = SecureRandom.hex(16), span_id = SecureRandom.hex(8), op = "http.server")
      super(measurements, data, span_recorder, trace_id, span_id, op)
      span_recorder.add(self) if span_recorder && !span_recorder.spans.include?(self)
    end

    def set_measurement(k, v, unit)
      self.measurements ||= {}
      measurements[k] = { value: v, unit: unit }
    end

    def set_data(k, v)
      self.data ||= {}
      data[k] = v
    end

    def start_child(**attrs)
      child = FakeSentrySpan.new(
        op: attrs[:op],
        description: attrs[:description],
        start_timestamp: attrs[:start_timestamp],
        timestamp: attrs[:timestamp],
        origin: attrs[:origin] || "manual",
        parent_span_id: span_id,
        span_recorder: span_recorder
      )
      span_recorder&.add(child)
      child
    end
  end

  class FakeOtelSpan
    attr_reader :name, :kind, :attributes

    def initialize(name:, kind: :internal, attributes: {}, recording: true)
      @name = name
      @kind = kind
      @attributes = attributes.dup
      @recording = recording
    end

    def recording?
      @recording
    end

    def set_attribute(k, v)
      @attributes[k] = v
    end
  end

  module FakeNotifications
    Subscription = Struct.new(:pattern, :subscriber)

    class Notifier
      def initialize(subs)
        @subs = subs
      end

      def listening?(event_name)
        @subs.any? { |s| s.pattern == event_name }
      end
    end

    module_function

    def reset!
      @subscriptions = []
    end

    def subscriptions
      @subscriptions ||= []
    end

    def notifier
      Notifier.new(subscriptions)
    end

    def subscribe(pattern, subscriber)
      sub = Subscription.new(pattern, subscriber)
      subscriptions << sub
      sub
    end

    def unsubscribe(sub)
      subscriptions.delete(sub)
    end

    def instrument(name, payload = {})
      id = SecureRandom.hex(4)
      active = subscriptions.select { |s| s.pattern == name }
      active.each { |s| s.subscriber.start(name, id, payload) }
      yield(payload) if block_given?
    ensure
      active&.each { |s| s.subscriber.finish(name, id, payload) }
    end
  end

  def install_fake_notifications!
    FakeNotifications.reset!
    unless defined?(::ActiveSupport::Notifications)
      @added_active_support = Module.new
      @added_active_support.const_set(:Notifications, FakeNotifications)
      Object.const_set(:ActiveSupport, @added_active_support)
    end
  end

  def install_fake_sentry!(tx, current_span: nil)
    scope = Struct.new(:tx, :sp).new(tx, current_span || tx)
    scope.define_singleton_method(:get_transaction) { self.tx }
    scope.define_singleton_method(:get_span) { self.sp }
    scope.define_singleton_method(:set_span) { |s| self.sp = s }
    sentry_mod = Module.new
    sentry_mod.define_singleton_method(:get_current_scope) { scope }
    sentry_mod.define_singleton_method(:utc_now) { Time.now.utc }
    sentry_mod.define_singleton_method(:with_child_span) do |**attrs, &blk|
      parent = scope.get_span || scope.get_transaction
      child = parent.start_child(**attrs)
      prev = scope.get_span
      scope.set_span(child)
      begin
        res = blk.call(child)
        child.finish
        res
      ensure
        scope.set_span(prev)
      end
    end
    Object.const_set(:Sentry, sentry_mod)
    scope
  end

  def setup
    Oxiscope::Rails.reset!
  end

  def teardown
    Object.send(:remove_const, :Sentry) if defined?(::Sentry)
    Object.send(:remove_const, :OpenTelemetry) if defined?(::OpenTelemetry)
    if @added_active_support && defined?(::ActiveSupport)
      Object.send(:remove_const, :ActiveSupport)
      @added_active_support = nil
    end
    Oxiscope::Rails.reset!
  end

  def test_extract_in_app_stack_filters_vendor_and_gem_frames
    Oxiscope::Rails.configure do |c|
      c.app_root = File.expand_path("..", __dir__)
      c.ignored_files = []
    end
    frames = Oxiscope::Rails.extract_in_app_stack(skip: 1)
    refute_empty frames
    assert_match(/\Atest\/oxiscope_rails_test\.rb:\d+:in /, frames.first)
    refute frames.any? { |f| f.include?("lib/oxiscope/rails.rb") }
  end

  def test_rack_middleware_records_allocations_and_content_type_even_on_raise
    tx = FakeSentryTx.new
    install_fake_sentry!(tx)

    otel_span = FakeOtelSpan.new(name: "GET /orders")
    trace_mod = Module.new
    trace_mod.define_singleton_method(:current_span) { otel_span }
    otel_mod = Module.new
    otel_mod.const_set(:Trace, trace_mod)
    Object.const_set(:OpenTelemetry, otel_mod)

    app = lambda do |_env|
      Array.new(100) { +"alloc" }
      [200, { "Content-Type" => "application/json; charset=utf-8" }, ["{}"]]
    end
    mw = Oxiscope::Rails::RackMiddleware.new(app)
    status, _headers, _body = mw.call({})
    assert_equal 200, status
    assert_operator tx.measurements.dig("oxiscope.allocations", :value), :>=, 50
    assert_equal "application/json; charset=utf-8", tx.data["http.response.content_type"]
    assert_operator otel_span.attributes["oxiscope.allocations"], :>=, 50

    boom_mw = Oxiscope::Rails::RackMiddleware.new(->(_env) { raise "boom" })
    assert_raises(RuntimeError) { boom_mw.call({}) }
    assert_operator tx.data["oxiscope.allocations"], :>=, 0
  end

  def test_sql_notification_and_otel_span_processor
    Oxiscope::Rails.configure do |c|
      c.app_root = File.expand_path("..", __dir__)
      c.ignored_files = []
    end

    tx = FakeSentryTx.new
    db_span = FakeSentrySpan.new(op: "db.sql.active_record", span_recorder: tx.span_recorder)
    tx.span_recorder.add(db_span)
    install_fake_sentry!(tx)

    Oxiscope::Rails.send(:handle_sql_notification, ["sql.active_record", 0.0, 0.01, "1", { name: "Product Load", sql: "SELECT * FROM products" }])
    assert_equal "db", db_span.data["oxiscope.category"]
    assert_kind_of Array, db_span.data["call_stack"]
    assert_includes db_span.data["code.stacktrace"], "test/oxiscope_rails_test.rb"

    proc = Oxiscope::Rails::OtelSpanProcessor.new
    otel_db = FakeOtelSpan.new(name: "SELECT products", kind: :client, attributes: { "db.system" => "sqlite" })
    proc.on_start(otel_db, nil)
    assert_equal "db", otel_db.attributes["oxiscope.category"]
    assert_includes otel_db.attributes["code.stacktrace"], "test/oxiscope_rails_test.rb"

    otel_mw = FakeOtelSpan.new(name: "Rack::Runtime")
    proc.on_start(otel_mw, nil)
    assert_equal "mw", otel_mw.attributes["oxiscope.category"]
    assert_equal 0, proc.force_flush
    assert_equal 0, proc.shutdown
  end

  def test_sql_notification_ignores_redis_spans_and_matches_exact_sql_description
    Oxiscope::Rails.configure do |c|
      c.app_root = File.expand_path("..", __dir__)
      c.ignored_files = []
    end

    tx = FakeSentryTx.new({}, {}, FakeRecorder.new, "abc123")
    redis_span = FakeSentrySpan.new(op: "db.redis", description: "GET rack::attack:allow2ban:ban:", span_recorder: tx.span_recorder)
    sql1 = FakeSentrySpan.new(op: "db.sql.active_record", description: 'SELECT "schools".* FROM "schools" LIMIT 1', span_recorder: tx.span_recorder)
    sql2 = FakeSentrySpan.new(op: "db.sql.active_record", description: 'SELECT "courses".* FROM "courses" LIMIT 1', span_recorder: tx.span_recorder)
    tx.span_recorder.add(redis_span)
    tx.span_recorder.add(sql1)
    install_fake_sentry!(tx)

    Oxiscope::Rails.send(:handle_sql_notification, ["sql.active_record", 0.0, 0.01, "1", { name: "School Load", sql: 'SELECT "schools".* FROM "schools" LIMIT 1' }])
    refute redis_span.data.key?("call_stack")
    assert_kind_of Array, sql1.data["call_stack"]

    tx.span_recorder.add(sql2)
    Oxiscope::Rails.send(:handle_sql_notification, ["sql.active_record", 0.0, 0.01, "2", { name: "Course Load", sql: 'SELECT "courses".* FROM "courses" LIMIT 1' }])
    assert_kind_of Array, sql2.data["call_stack"]

    Oxiscope::Rails.send(:handle_sql_notification, ["sql.active_record", 0.0, 0.01, "3", { name: "Order Load", sql: 'SELECT "orders".* FROM "orders" LIMIT 1' }])
    assert_equal 1, tx.span_recorder.spans.count { |s| s.respond_to?(:description) && s.description == 'SELECT "courses".* FROM "courses" LIMIT 1' }
    refute redis_span.data.key?("code.stacktrace")
  end

  def test_sidekiq_middleware_records_allocations_and_sets_rails_event_trace_id
    tx = FakeSentryTx.new({}, {}, FakeRecorder.new, "tracedeadbeef1234")
    install_fake_sentry!(tx)

    captured_context = {}
    fake_event = Object.new
    fake_event.define_singleton_method(:set_context) { |**kwargs| captured_context.merge!(kwargs) }
    rails_stub = Module.new
    rails_stub.define_singleton_method(:event) { fake_event }
    removed_rails = false
    unless defined?(::Rails)
      Object.const_set(:Rails, rails_stub)
      removed_rails = true
    end

    mw = Oxiscope::Rails::SidekiqMiddleware.new
    assert_raises(RuntimeError) do
      mw.call(Object.new, {}, "default") do
        Array.new(120) { +"job-alloc" }
        raise "job boom"
      end
    end
    assert_equal "tracedeadbeef1234", captured_context[:trace_id]
    assert_operator tx.measurements.dig("oxiscope.allocations", :value), :>=, 80
    assert_operator tx.data["oxiscope.allocations"], :>=, 80
  ensure
    Object.send(:remove_const, :Rails) if removed_rails && defined?(::Rails)
  end

  def test_sql_handler_skips_stack_walk_without_sampled_tx_and_never_mutates_otel_enclosing_span
    stack_walks = 0
    orig_extract = Oxiscope.method(:extract_in_app_stack)
    Oxiscope.define_singleton_method(:extract_in_app_stack) do |**kw|
      stack_walks += 1
      orig_extract.call(**kw)
    end

    controller_span = FakeOtelSpan.new(name: "OrdersController#index", attributes: { "oxiscope.category" => "app" })
    trace_mod = Module.new
    trace_mod.define_singleton_method(:current_span) { controller_span }
    otel_mod = Module.new
    otel_mod.const_set(:Trace, trace_mod)
    Object.const_set(:OpenTelemetry, otel_mod)

    Oxiscope::Rails.send(:handle_sql_notification, ["sql.active_record", 0.0, 0.01, "1", { name: "Product Load", sql: "SELECT * FROM products" }])
    assert_equal 0, stack_walks
    assert_equal "app", controller_span.attributes["oxiscope.category"]
    refute controller_span.attributes.key?("code.stacktrace")

    unsampled_tx = FakeSentryTx.new
    unsampled_tx.define_singleton_method(:sampled) { false }
    install_fake_sentry!(unsampled_tx)

    Oxiscope::Rails.send(:handle_sql_notification, ["sql.active_record", 0.0, 0.01, "1", { name: "Product Load", sql: "SELECT * FROM products" }])
    assert_equal 0, stack_walks

    Oxiscope::Rails.configure { |c| c.enabled = false }
    assert_equal false, Oxiscope::Rails.install!
  ensure
    Oxiscope.define_singleton_method(:extract_in_app_stack, orig_extract) if orig_extract
  end

  def test_opt_in_subscribers_default_off_and_install_idempotency
    install_fake_notifications!
    tx = FakeSentryTx.new
    install_fake_sentry!(tx)

    assert Oxiscope::Rails.install!(app_root: File.expand_path("..", __dir__))
    assert_equal ["sql.active_record"], FakeNotifications.subscriptions.map(&:pattern)
    refute FakeNotifications.notifier.listening?("process_middleware.action_dispatch")

    %w[
      render_partial.action_view
      render_collection.action_view
      render_layout.action_view
      instantiation.active_record
      process_middleware.action_dispatch
    ].each do |evt|
      FakeNotifications.instrument(evt, { identifier: "/app/views/a.html.erb", count: 5, record_count: 3, middleware: "Rack::Runtime" })
    end
    assert_equal 1, tx.span_recorder.spans.length

    # Railtie middleware initializer subscribes before install!; install! must not double-subscribe.
    Oxiscope::Rails.reset!
    FakeNotifications.reset!
    Oxiscope::Rails.configure { |c| c.capture_middleware = true }
    assert Oxiscope::Rails.install_middleware_subscriber!
    assert_equal 1, FakeNotifications.subscriptions.count { |s| s.pattern == "process_middleware.action_dispatch" }
    assert Oxiscope::Rails.install!(app_root: File.expand_path("..", __dir__))
    assert_equal 1, FakeNotifications.subscriptions.count { |s| s.pattern == "process_middleware.action_dispatch" }
  end

  def test_opt_in_subscribers_emit_canonical_spans_apply_thresholds_and_reparent_tree
    install_fake_notifications!
    app_root = "/srv/myapp"
    Oxiscope::Rails.configure do |c|
      c.app_root = app_root
      c.ignored_files = []
      c.capture_partials = true
      c.capture_collections = true
      c.capture_layouts = true
      c.capture_instantiation = true
      c.capture_middleware = true
      c.partial_threshold_ms = 2.0
      c.middleware_threshold_ms = 2.0
      c.instantiation_threshold_ms = 0.0
    end
    # Simulate sentry-rails ActionViewSubscriber subscribed before after: :finisher_hook install!
    FakeNotifications.subscribe("render_template.action_view", Struct.new(:block).new(nil).tap do |sub|
      sub.define_singleton_method(:start) { |_n, _id, payload| payload[:sentry_t0] = Time.now.utc.to_f }
      sub.define_singleton_method(:finish) do |_n, _id, payload|
        Sentry.with_child_span(
          op: "template.render_template.action_view",
          description: payload[:identifier],
          start_timestamp: payload[:sentry_t0],
          origin: "auto.template.rails"
        ) { |_sp| }
      end
    end)

    Oxiscope::Rails.install!(app_root: app_root)

    tx = FakeSentryTx.new
    install_fake_sentry!(tx)

    FakeNotifications.instrument("process_middleware.action_dispatch", middleware: "Oxiscope::RackMiddleware") do
      # Fast outer middleware (0ms own work around slow child) -> filtered out by middleware_threshold_ms = 2.0
      FakeNotifications.instrument("process_middleware.action_dispatch", middleware: "Rack::Runtime") do
        # Slow middleware (~4ms own work) -> kept
        FakeNotifications.instrument("process_middleware.action_dispatch", middleware: "Rack::Attack") do
          sleep 0.004
          Sentry.with_child_span(op: "view.process_action.action_controller", description: "OrdersController#show") do
            FakeNotifications.instrument("render_layout.action_view", identifier: "#{app_root}/app/views/layouts/application.html.erb") do
              FakeNotifications.instrument("render_template.action_view", identifier: "#{app_root}/app/views/orders/show.html.erb") do
                FakeNotifications.instrument("render_collection.action_view", identifier: "#{app_root}/app/views/orders/_item.html.erb", count: 20, cache_hits: 8, layout: "#{app_root}/app/views/layouts/card.html.erb") do
                  FakeNotifications.instrument("render_partial.action_view", identifier: "#{app_root}/app/views/shared/_fast.html.erb") do
                    # filtered out (< 2ms)
                  end
                  FakeNotifications.instrument("render_partial.action_view", identifier: "#{app_root}/app/views/orders/_summary.html.erb", cache_hit: :miss) do
                    sleep 0.004
                    Sentry.with_child_span(op: "db.sql.active_record", description: 'SELECT "line_items".* FROM "line_items"') { }
                    FakeNotifications.instrument("instantiation.active_record", record_count: 20, class_name: "LineItem")
                  end
                end
              end
            end
          end
        end
      end
    end

    spans = tx.span_recorder.spans
    ops = spans.map { |s| s == tx ? "tx" : s.op }
    refute spans.any? { |s| s != tx && s.description == "Oxiscope::RackMiddleware" }
    refute spans.any? { |s| s != tx && s.description == "Rack::Runtime" }
    refute spans.any? { |s| s != tx && s.description == "app/views/shared/_fast.html.erb" }

    mw_span = spans.find { |s| s != tx && s.op == "middleware.rack" && s.description == "Rack::Attack" }
    ctrl_span = spans.find { |s| s != tx && s.op == "view.process_action.action_controller" }
    layout_span = spans.find { |s| s != tx && s.op == "template.render_layout" }
    tpl_span = spans.find { |s| s != tx && s.op == "template.render_template.action_view" }
    coll_span = spans.find { |s| s != tx && s.op == "template.render_collection" }
    partial_span = spans.find { |s| s != tx && s.op == "template.render_partial" }
    sql_span = spans.find { |s| s != tx && s.op == "db.sql.active_record" }
    inst_span = spans.find { |s| s != tx && s.op == "db.orm.instantiate" }

    assert mw_span, "expected middleware.rack span in #{ops.inspect}"
    assert layout_span
    assert tpl_span
    assert coll_span
    assert partial_span
    assert inst_span

    # Verify canonical attributes and normalized view identifiers
    assert_equal "mw", mw_span.data["oxiscope.category"]
    assert_equal "app/views/layouts/application.html.erb", layout_span.description
    assert_equal "view", layout_span.data["oxiscope.category"]
    assert_equal "app/views/orders/_item.html.erb", coll_span.description
    assert_equal 20, coll_span.data["count"]
    assert_equal 8, coll_span.data["cache_hits"]
    assert_equal "app/views/layouts/card.html.erb", coll_span.data["layout"]
    assert_equal "app/views/orders/_summary.html.erb", partial_span.description
    assert_equal "miss", partial_span.data["cache_hit"]
    assert_equal "LineItem", inst_span.description
    assert_equal "db", inst_span.data["oxiscope.category"]
    assert_equal 20, inst_span.data["record_count"]
    assert_equal "LineItem", inst_span.data["class_name"]
    assert_equal 20, inst_span.data["db.orm.record_count"]

    # Verify reparented hierarchy: tx -> mw -> ctrl -> layout -> tpl -> coll -> partial -> [sql, inst]
    assert_equal tx.span_id, mw_span.parent_span_id
    assert_equal mw_span.span_id, ctrl_span.parent_span_id
    assert_equal ctrl_span.span_id, layout_span.parent_span_id
    assert_equal layout_span.span_id, tpl_span.parent_span_id
    assert_equal tpl_span.span_id, coll_span.parent_span_id
    assert_equal coll_span.span_id, partial_span.parent_span_id
    assert_equal partial_span.span_id, sql_span.parent_span_id
    assert_equal partial_span.span_id, inst_span.parent_span_id
  end

  def test_span_recorder_cap_and_unsampled_notifications_do_not_corrupt_spans
    install_fake_notifications!
    Oxiscope::Rails.configure do |c|
      c.capture_partials = true
      c.capture_collections = true
      c.capture_layouts = true
      c.capture_instantiation = true
      c.capture_middleware = true
    end
    Oxiscope::Rails.install!(app_root: File.expand_path("..", __dir__))

    # Unsampled transaction short-circuits before allocating frames on NotificationSubscriber
    unsampled_tx = FakeSentryTx.new
    unsampled_tx.define_singleton_method(:sampled) { false }
    install_fake_sentry!(unsampled_tx)
    FakeNotifications.instrument("render_partial.action_view", identifier: "/app/views/a.html.erb") do
      FakeNotifications.instrument("instantiation.active_record", record_count: 5, class_name: "Order")
    end
    assert_nil Thread.current[Oxiscope::Rails::NotificationSubscriber::STACK_KEY]
    assert_equal 1, unsampled_tx.span_recorder.spans.length

    # SpanRecorder cap (max_length = 2: tx + sql) drops child without mutating sql.parent_span_id
    Object.send(:remove_const, :Sentry)
    capped_tx = FakeSentryTx.new({}, {}, FakeRecorder.new([], max_length: 2))
    install_fake_sentry!(capped_tx)
    sql_span = nil
    FakeNotifications.instrument("render_partial.action_view", identifier: "/app/views/a.html.erb") do
      sql_span = capped_tx.start_child(op: "db.sql.active_record", description: "SELECT 1")
    end
    assert_equal 2, capped_tx.span_recorder.spans.length
    assert_equal capped_tx.span_id, sql_span.parent_span_id
  end

  def test_notification_subscriber_attaches_per_span_native_allocations
    skip "native extension not built in current load path" unless Oxiscope.native_allocations_enabled?

    Oxiscope::Rails.configure do |c|
      c.app_root = File.expand_path("..", __dir__)
      c.ignored_files = []
      c.capture_partials = true
      c.capture_instantiation = true
    end

    tx = FakeSentryTx.new
    sql_span = FakeSentrySpan.new(op: "db.sql.active_record", description: "SELECT * FROM users", parent_span_id: tx.span_id, span_recorder: tx.span_recorder)
    tx.span_recorder.add(sql_span)
    install_fake_sentry!(tx)

    alloc_start = Oxiscope::NativeAllocations.start!
    partial_sub = Oxiscope::Rails::NotificationSubscriber.new do |args, alloc_delta, frame|
      Oxiscope::Rails.send(:handle_partial_notification, args, alloc_delta: alloc_delta, frame: frame)
    end
    sql_sub = Oxiscope::Rails::NotificationSubscriber.new do |args, alloc_delta|
      Oxiscope::Rails.send(:handle_sql_notification, args, alloc_delta: alloc_delta)
    end
    inst_sub = Oxiscope::Rails::NotificationSubscriber.new do |args, alloc_delta, frame|
      Oxiscope::Rails.send(:handle_instantiation_notification, args, alloc_delta: alloc_delta, frame: frame)
    end

    partial_sub.start("render_partial.action_view", "0", {})
    Array.new(60) { +"partial_alloc" }

    sql_sub.start("sql.active_record", "1", {})
    Array.new(50) { +"sql_row" }
    sql_sub.finish("sql.active_record", "1", { name: "User Load", sql: "SELECT * FROM users" })

    inst_sub.start("instantiation.active_record", "2", {})
    Array.new(30) { +"model_obj" }
    inst_sub.finish("instantiation.active_record", "2", { record_count: 4, class_name: "User" })

    partial_sub.finish("render_partial.action_view", "0", { identifier: "app/views/users/_row.html.erb" })
    Oxiscope::NativeAllocations.finish!(alloc_start)

    partial_span = tx.span_recorder.spans.find { |s| s != tx && s.op == "template.render_partial" }
    inst_span = tx.span_recorder.spans.find { |s| s != tx && s.op == "db.orm.instantiate" }

    assert_operator sql_span.data["oxiscope.allocations"], :>=, 50
    assert_operator inst_span.data["oxiscope.allocations"], :>=, 30
    assert_equal 4, inst_span.data["record_count"]
    assert_equal "User", inst_span.data["class_name"]
    assert_operator partial_span.data["oxiscope.allocations"], :>=, 60
    assert_operator partial_span.data["oxiscope.allocations"], :<, 150
  end

  def test_railtie_initializers_preserve_engine_autoload_paths_tsort_order
    require "tsort"
    install_fake_notifications!

    init_struct = Struct.new(:name, :before, :after, :block)
    collection_cls = Class.new do
      include TSort

      def initialize
        @collection = []
        @order = Hash.new { |h, k| h[k] = [] }
        @resolve = Hash.new { |h, k| h[k] = [] }
      end

      def <<(init)
        @collection << init
        @order[init.before] << init.name if init.before
        @order[init.name] << init.after if init.after
        @resolve[init.name] << init
        self
      end

      def has?(name)
        @resolve.key?(name)
      end

      def last
        @collection.last
      end

      def to_a
        @collection
      end

      def tsort_each_node(&block)
        @collection.each(&block)
      end

      def tsort_each_child(init, &block)
        @order[init.name].each do |dep|
          @resolve[dep].each(&block)
        end
      end
    end

    railtie_base = Class.new do
      def self.initializers
        @initializers ||= []
      end

      def self.initializer(name, opts = {}, &blk)
        opts = opts.dup
        opts[:after] ||= initializers.last&.first unless initializers.any? { |n, *| n == opts[:before] }
        initializers << [name, opts, blk]
      end
    end
    rails_stub = Module.new
    rails_stub.const_set(:Railtie, railtie_base)
    Object.const_set(:Rails, rails_stub)

    prev_verbose = $VERBOSE
    $VERBOSE = nil
    load File.expand_path("../lib/oxiscope/rails.rb", __dir__)
    $VERBOSE = prev_verbose

    oxiscope_inits = Oxiscope::Rails::Railtie.initializers
    mw_decl = oxiscope_inits.find { |n, *| n == "oxiscope_rails.middleware" }
    defer_decl = oxiscope_inits.find { |n, *| n == "oxiscope_rails.defer_install" }
    assert mw_decl
    assert defer_decl
    assert_equal :build_middleware_stack, mw_decl[1][:before]
    assert_nil mw_decl[1][:after]
    assert_nil defer_decl[1][:before]

    autoload_paths = []
    middlewares = []
    middlewares.define_singleton_method(:use) { |klass| middlewares << klass }
    after_init_cbs = []
    cfg = Struct.new(:middleware).new(middlewares)
    cfg.define_singleton_method(:after_initialize) { |&blk| after_init_cbs << blk }
    app = Struct.new(:config, :root).new(cfg, "/srv/app")

    late_middleware = Class.new
    late_railtie = Class.new(railtie_base) do
      initializer "late_railtie.set_autoload_paths" do |_app|
        autoload_paths.concat(["/srv/app/spec/components/previews"])
      end

      initializer "late_railtie.add_middleware" do |a|
        a.config.middleware.use(late_middleware)
      end
    end

    executed = []
    mw_listening_at_build = nil
    col = collection_cls.new

    [
      Oxiscope::Rails::Railtie.initializers,
      late_railtie.initializers,
      [
        [:load_config_initializers, {}, ->(_a) { Oxiscope.configure { |c| c.capture_middleware = true } }],
        [:setup_main_autoloader, { after: :load_config_initializers }, ->(_a) { autoload_paths.freeze }],
        [:build_middleware_stack, { after: :setup_main_autoloader }, ->(_a) {
          mw_listening_at_build = FakeNotifications.notifier.listening?("process_middleware.action_dispatch")
          middlewares.freeze
        }],
        [:finisher_hook, { after: :build_middleware_stack }, ->(a) { after_init_cbs.each { |cb| cb.call(a) } }]
      ]
    ].each do |group|
      group.each do |name, opts, blk|
        col << init_struct.new(name, opts[:before], opts[:after], blk)
      end
    end

    col.tsort_each do |init|
      executed << init.name
      init.block.call(app)
    end

    assert autoload_paths.frozen?
    assert_equal ["/srv/app/spec/components/previews"], autoload_paths
    assert middlewares.frozen?
    assert_includes middlewares, Oxiscope::RackMiddleware
    assert_includes middlewares, late_middleware
    assert_equal true, mw_listening_at_build
    assert Oxiscope::Rails.installed?
    assert_same Oxiscope::Web, Oxiscope::Rails::Web
    assert_operator executed.index("late_railtie.set_autoload_paths"), :<, executed.index(:load_config_initializers)
    assert_operator executed.index("late_railtie.add_middleware"), :<, executed.index(:load_config_initializers)
  ensure
    $VERBOSE = prev_verbose unless prev_verbose.nil?
    Object.send(:remove_const, :Rails) if defined?(::Rails)
    if Oxiscope::Rails.const_defined?(:Railtie, false)
      Oxiscope::Rails.send(:remove_const, :Railtie)
    end
  end
end
