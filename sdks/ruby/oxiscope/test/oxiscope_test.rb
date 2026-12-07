# frozen_string_literal: true

require "minitest/autorun"
require "oxiscope"

class OxiscopeTest < Minitest::Test
  FakeSentryTx = Struct.new(:measurements, :data, :trace_id) do
    def set_measurement(k, v, unit)
      self.measurements ||= {}
      measurements[k] = { value: v, unit: unit }
    end

    def set_data(k, v)
      self.data ||= {}
      data[k] = v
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

  def setup
    Oxiscope.reset!
  end

  def teardown
    Object.send(:remove_const, :Sentry) if defined?(::Sentry)
    Object.send(:remove_const, :OpenTelemetry) if defined?(::OpenTelemetry)
    Oxiscope.reset!
  end

  def test_extract_in_app_stack_excludes_gem_frames
    Oxiscope.configure do |c|
      c.app_root = File.expand_path("..", __dir__)
      c.ignored_files = []
    end
    frames = Oxiscope.extract_in_app_stack(skip: 1)
    refute_empty frames
    assert_match(/\Atest\/oxiscope_test\.rb:\d+:in /, frames.first)
    refute frames.any? { |f| f.include?("lib/oxiscope.rb") }
  end

  def test_rack_and_sidekiq_middleware_record_allocations
    tx = FakeSentryTx.new({}, {}, "deadbeef12345678")
    scope = Struct.new(:tx).new(tx)
    scope.define_singleton_method(:get_transaction) { self.tx }
    sentry_mod = Module.new
    sentry_mod.define_singleton_method(:get_current_scope) { scope }
    Object.const_set(:Sentry, sentry_mod)

    assert_equal "deadbeef12345678", Oxiscope.active_trace_id

    mw = Oxiscope::RackMiddleware.new(lambda { |_env|
      Array.new(80) { +"alloc" }
      [200, { "Content-Type" => "application/json" }, ["{}"]]
    })
    status, = mw.call({})
    assert_equal 200, status
    assert_operator tx.measurements.dig("oxiscope.allocations", :value), :>=, 50
    assert_equal "application/json", tx.data["http.response.content_type"]

    job_mw = Oxiscope::SidekiqMiddleware.new
    job_mw.call(Object.new, {}, "default") { Array.new(60) { +"job" } }
    assert_operator tx.data["oxiscope.allocations"], :>=, 40
  end

  def test_otel_span_processor_marks_categories_and_stacks
    Oxiscope.configure do |c|
      c.app_root = File.expand_path("..", __dir__)
      c.ignored_files = []
    end
    proc = Oxiscope::OtelSpanProcessor.new

    otel_db = FakeOtelSpan.new(name: "SELECT 1", kind: :client, attributes: { "db.system" => "postgres" })
    proc.on_start(otel_db, nil)
    assert_equal "db", otel_db.attributes["oxiscope.category"]
    assert_includes otel_db.attributes["code.stacktrace"], "test/oxiscope_test.rb"

    otel_mw = FakeOtelSpan.new(name: "Rack::Head")
    proc.on_start(otel_mw, nil)
    assert_equal "mw", otel_mw.attributes["oxiscope.category"]
    assert_equal 0, proc.force_flush
    assert_equal 0, proc.shutdown
  end

  def test_enabled_toggle_and_unsampled_fast_paths
    Oxiscope.configure do |c|
      c.app_root = File.expand_path("..", __dir__)
      c.ignored_files = []
    end

    stack_calls = 0
    orig_extract = Oxiscope.method(:extract_in_app_stack)
    Oxiscope.define_singleton_method(:extract_in_app_stack) do |**kw|
      stack_calls += 1
      orig_extract.call(**kw)
    end

    proc = Oxiscope::OtelSpanProcessor.new
    non_rec = FakeOtelSpan.new(name: "SELECT 1", kind: :client, attributes: { "db.system.name" => "postgresql" }, recording: false)
    proc.on_start(non_rec, nil)
    assert_equal 0, stack_calls
    refute non_rec.attributes.key?("oxiscope.category")

    rec_v2 = FakeOtelSpan.new(name: "SELECT 2", kind: :client, attributes: { "db.system.name" => "postgresql" }, recording: true)
    proc.on_start(rec_v2, nil)
    assert_equal 1, stack_calls
    assert_equal "db", rec_v2.attributes["oxiscope.category"]

    unsampled_tx = FakeSentryTx.new({}, {}, "0000")
    unsampled_tx.define_singleton_method(:sampled) { false }
    scope = Struct.new(:tx).new(unsampled_tx)
    scope.define_singleton_method(:get_transaction) { self.tx }
    sentry_mod = Module.new
    sentry_mod.define_singleton_method(:get_current_scope) { scope }
    Object.const_set(:Sentry, sentry_mod)
    refute Oxiscope.recording_trace?

    Oxiscope.configure { |c| c.enabled = false }
    refute Oxiscope.enabled?
    assert_equal false, Oxiscope.install!
    rec_disabled = FakeOtelSpan.new(name: "SELECT 3", kind: :client, attributes: { "db.system" => "postgresql" }, recording: true)
    proc.on_start(rec_disabled, nil)
    assert_equal 1, stack_calls

    old_env = ENV["OXISCOPE_ENABLED"]
    ENV["OXISCOPE_ENABLED"] = "0"
    Oxiscope.reset!
    refute Oxiscope.enabled?
  ensure
    ENV["OXISCOPE_ENABLED"] = old_env
    Oxiscope.define_singleton_method(:extract_in_app_stack, orig_extract) if orig_extract
  end
end
