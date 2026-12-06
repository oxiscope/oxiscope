# frozen_string_literal: true

require "minitest/autorun"
require "oxiscope-rails"

class OxiscopeRailsTest < Minitest::Test
  FakeSentrySpan = Struct.new(:op, :data) do
    def set_data(k, v)
      self.data ||= {}
      data[k] = v
    end
  end

  FakeSentryTx = Struct.new(:measurements, :data, :span_recorder) do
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
end
