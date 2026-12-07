# frozen_string_literal: true

require "minitest/autorun"
require "oxiscope-rails"

class OxiscopeRailsTest < Minitest::Test
  FakeSentrySpan = Struct.new(:op, :data, :description) do
    def set_data(k, v)
      self.data ||= {}
      data[k] = v
    end
  end

  FakeSentryTx = Struct.new(:measurements, :data, :span_recorder, :trace_id) do
    def set_measurement(k, v, unit)
      self.measurements ||= {}
      measurements[k] = { value: v, unit: unit }
    end

    def set_data(k, v)
      self.data ||= {}
      data[k] = v
    end
  end

  FakeRecorder = Struct.new(:spans)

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

  def setup
    Oxiscope::Rails.reset!
  end

  def teardown
    Object.send(:remove_const, :Sentry) if defined?(::Sentry)
    Object.send(:remove_const, :OpenTelemetry) if defined?(::OpenTelemetry)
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
    tx = FakeSentryTx.new({}, {}, FakeRecorder.new([]))
    scope = Struct.new(:tx).new(tx)
    scope.define_singleton_method(:get_transaction) { self.tx }
    sentry_mod = Module.new
    sentry_mod.define_singleton_method(:get_current_scope) { scope }
    Object.const_set(:Sentry, sentry_mod)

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

    db_span = FakeSentrySpan.new("db.sql.active_record", {})
    tx = FakeSentryTx.new({}, {}, FakeRecorder.new([db_span]))
    scope = Struct.new(:tx).new(tx)
    scope.define_singleton_method(:get_transaction) { self.tx }
    sentry_mod = Module.new
    sentry_mod.define_singleton_method(:get_current_scope) { scope }
    Object.const_set(:Sentry, sentry_mod)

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

    redis_span = FakeSentrySpan.new("db.redis", {}, "GET rack::attack:allow2ban:ban:")
    sql1 = FakeSentrySpan.new("db.sql.active_record", {}, 'SELECT "schools".* FROM "schools" LIMIT 1')
    sql2 = FakeSentrySpan.new("db.sql.active_record", {}, 'SELECT "courses".* FROM "courses" LIMIT 1')
    tx = FakeSentryTx.new({}, {}, FakeRecorder.new([redis_span, sql1]), "abc123")
    scope = Struct.new(:tx).new(tx)
    scope.define_singleton_method(:get_transaction) { self.tx }
    sentry_mod = Module.new
    sentry_mod.define_singleton_method(:get_current_scope) { scope }
    Object.const_set(:Sentry, sentry_mod)

    # First query arrives when only redis_span + sql1 exist; redis_span must stay untouched.
    Oxiscope::Rails.send(:handle_sql_notification, ["sql.active_record", 0.0, 0.01, "1", { name: "School Load", sql: 'SELECT "schools".* FROM "schools" LIMIT 1' }])
    refute redis_span.data.key?("call_stack")
    assert_kind_of Array, sql1.data["call_stack"]

    # Second query pushes sql2; sql1 already has code.stacktrace so only sql2 gets annotated,
    # and if sql3 arrives BEFORE Sentry pushes sql3 (off-by-one), sql1/sql2 must NOT be overwritten.
    tx.span_recorder.spans << sql2
    Oxiscope::Rails.send(:handle_sql_notification, ["sql.active_record", 0.0, 0.01, "2", { name: "Course Load", sql: 'SELECT "courses".* FROM "courses" LIMIT 1' }])
    assert_kind_of Array, sql2.data["call_stack"]

    Oxiscope::Rails.send(:handle_sql_notification, ["sql.active_record", 0.0, 0.01, "3", { name: "Order Load", sql: 'SELECT "orders".* FROM "orders" LIMIT 1' }])
    assert_equal 1, tx.span_recorder.spans.count { |s| s.description == 'SELECT "courses".* FROM "courses" LIMIT 1' }
    refute redis_span.data.key?("code.stacktrace")
  end

  def test_sidekiq_middleware_records_allocations_and_sets_rails_event_trace_id
    tx = FakeSentryTx.new({}, {}, FakeRecorder.new([]), "tracedeadbeef1234")
    scope = Struct.new(:tx).new(tx)
    scope.define_singleton_method(:get_transaction) { self.tx }
    sentry_mod = Module.new
    sentry_mod.define_singleton_method(:get_current_scope) { scope }
    Object.const_set(:Sentry, sentry_mod)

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

    # Even with an active recording OTel controller span, handle_sql_notification
    # must neither walk stacks nor corrupt the controller span category (#11, #17).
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

    # With an explicit unsampled Sentry transaction, stack walk is also skipped.
    unsampled_tx = FakeSentryTx.new({}, {}, FakeRecorder.new([FakeSentrySpan.new("db.sql.active_record", {})]))
    unsampled_tx.define_singleton_method(:sampled) { false }
    scope = Struct.new(:tx).new(unsampled_tx)
    scope.define_singleton_method(:get_transaction) { self.tx }
    sentry_mod = Module.new
    sentry_mod.define_singleton_method(:get_current_scope) { scope }
    Object.const_set(:Sentry, sentry_mod)

    Oxiscope::Rails.send(:handle_sql_notification, ["sql.active_record", 0.0, 0.01, "1", { name: "Product Load", sql: "SELECT * FROM products" }])
    assert_equal 0, stack_walks

    # When OXISCOPE_ENABLED is false, install! is a no-op.
    Oxiscope::Rails.configure { |c| c.enabled = false }
    assert_equal false, Oxiscope::Rails.install!
  ensure
    Oxiscope.define_singleton_method(:extract_in_app_stack, orig_extract) if orig_extract
  end

  def test_notification_subscriber_attaches_per_span_native_allocations
    skip "native extension not built in current load path" unless Oxiscope.native_allocations_enabled?

    Oxiscope::Rails.configure do |c|
      c.app_root = File.expand_path("..", __dir__)
      c.ignored_files = []
    end

    sql_span = FakeSentrySpan.new("db.sql.active_record", {}, "SELECT * FROM users")
    inst_span = FakeSentrySpan.new("instantiation.active_record", {}, "User")
    tx = FakeSentryTx.new({}, {}, FakeRecorder.new([sql_span, inst_span]))
    scope = Struct.new(:tx).new(tx)
    scope.define_singleton_method(:get_transaction) { self.tx }
    sentry_mod = Module.new
    sentry_mod.define_singleton_method(:get_current_scope) { scope }
    Object.const_set(:Sentry, sentry_mod)

    alloc_start = Oxiscope::NativeAllocations.start!
    sql_sub = Oxiscope::Rails::NotificationSubscriber.new do |args, alloc_delta|
      Oxiscope::Rails.send(:handle_sql_notification, args, alloc_delta: alloc_delta)
    end
    sql_sub.start("sql.active_record", "1", {})
    Array.new(50) { +"sql_row" }
    sql_sub.finish("sql.active_record", "1", { name: "User Load", sql: "SELECT * FROM users" })

    inst_sub = Oxiscope::Rails::NotificationSubscriber.new do |args, alloc_delta|
      Oxiscope::Rails.send(:handle_instantiation_notification, args, alloc_delta: alloc_delta)
    end
    inst_sub.start("instantiation.active_record", "2", {})
    Array.new(30) { +"model_obj" }
    inst_sub.finish("instantiation.active_record", "2", { record_count: 4 })

    Oxiscope::NativeAllocations.finish!(alloc_start)

    assert_operator sql_span.data["oxiscope.allocations"], :>=, 50
    assert_operator inst_span.data["oxiscope.allocations"], :>=, 30
    assert_equal 4, inst_span.data["db.orm.record_count"]
  end
end
