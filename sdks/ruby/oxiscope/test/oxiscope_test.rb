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
    if Oxiscope.const_defined?(:SentrySplitTransport, false)
      Oxiscope.send(:remove_const, :SentrySplitTransport)
      Oxiscope.autoload(:SentrySplitTransport, "oxiscope/sentry_split_transport")
    end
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
    status, = mw.call({
      "REQUEST_METHOD" => "GET",
      "action_dispatch.route_uri_pattern" => "/orders/:id(.:format)",
      "action_dispatch.request.parameters" => { "controller" => "api/v1/orders", "action" => "show" }
    })
    assert_equal 200, status
    assert_operator tx.measurements.dig("oxiscope.allocations", :value), :>=, 50
    assert_equal "application/json", tx.data["http.response.content_type"]
    assert_equal "GET /orders/:id", tx.data["http.route"]
    assert_equal "Api::V1::OrdersController#show", tx.data["oxiscope.handler"]

    tx_sinatra = FakeSentryTx.new({}, {}, "deadbeef12345679")
    scope_sinatra = Struct.new(:tx).new(tx_sinatra)
    scope_sinatra.define_singleton_method(:get_transaction) { self.tx }
    sentry_mod.define_singleton_method(:get_current_scope) { scope_sinatra }
    mw.call({ "sinatra.route" => "POST /webhooks/:provider" })
    assert_equal "POST /webhooks/:provider", tx_sinatra.data["http.route"]

    sentry_mod.define_singleton_method(:get_current_scope) { scope }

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

  def test_native_per_thread_allocations_gc_time_and_fallback
    skip "native extension not built in current load path" unless Oxiscope.native_allocations_enabled?

    tx = FakeSentryTx.new({}, {}, "feedface12345678")
    scope = Struct.new(:tx).new(tx)
    scope.define_singleton_method(:get_transaction) { self.tx }
    sentry_mod = Module.new
    sentry_mod.define_singleton_method(:get_current_scope) { scope }
    sentry_mod.define_singleton_method(:with_child_span) do |**_opts, &blk|
      sp = Struct.new(:data).new({})
      sp.define_singleton_method(:set_data) { |k, v| data[k] = v }
      blk.call(sp)
      sp
    end
    Object.const_set(:Sentry, sentry_mod)

    child_span = nil
    mw = Oxiscope::RackMiddleware.new(lambda { |_env|
      bg = Thread.new do
        50_000.times { +"noise_string_allocation" }
      end
      Array.new(120) { +"req" }
      child_span = Oxiscope.trace_middleware("Rack::Sample") do
        Array.new(90) { +"mw" }
      end
      bg.join
      [200, { "Content-Type" => "application/json" }, ["{}"]]
    })
    mw.call({})

    assert_equal false, tx.data["oxiscope.allocations_approximate"]
    assert_operator tx.data["oxiscope.allocations"], :>=, 150
    assert_operator tx.data["oxiscope.allocations"], :<, 10_000
    assert_operator tx.measurements.dig("oxiscope.gc_time_ms", :value), :>=, 0
    assert_operator child_span.data["oxiscope.allocations"], :>=, 80
    refute Oxiscope::NativeAllocations.active?

    Oxiscope.configure { |c| c.native_allocations = false }
    mw.call({})
    assert_equal true, tx.data["oxiscope.allocations_approximate"]
  end

  def test_sentry_split_transport_routes_apm_isolates_failures_and_thins_upstream
    dsn_cls = Class.new do
      attr_reader :public_key, :project_id

      def initialize(raw)
        @raw = raw.to_s
        uri = URI.parse(@raw)
        @public_key = uri.user
        @project_id = uri.path.delete("/")
      end

      def valid?
        !@public_key.nil? && !@public_key.empty? && !@project_id.empty?
      end

      def to_s
        @raw
      end
    end

    env_cls = Struct.new(:headers, :items) do
      def initialize(headers = {}, items = [])
        super(headers, items)
      end
    end
    item_cls = Struct.new(:type, :payload)

    sent_upstream = []
    sent_oxiscope = []
    fail_oxiscope = false

    http_transport_cls = Class.new do
      def initialize(config)
        @config = config
      end

      define_method(:send_envelope) do |envelope|
        if @config.dsn.to_s.include?("oxi.local")
          raise Errno::ECONNREFUSED, "oxiscope down" if fail_oxiscope

          sent_oxiscope << envelope
        else
          sent_upstream << envelope
        end
      end

      def log_debug(_msg); end
    end

    require "uri"
    sentry_mod = Module.new
    sentry_mod.const_set(:DSN, dsn_cls)
    sentry_mod.const_set(:Envelope, env_cls)
    sentry_mod.const_set(:HTTPTransport, http_transport_cls)
    Object.const_set(:Sentry, sentry_mod)

    Oxiscope.configure do |c|
      c.dsn = "http://oxikey@oxi.local/1"
      c.upstream_traces_sample_rate = 0.05
    end

    cfg = Struct.new(:dsn, :sdk_logger, :transport, :send_client_reports)
                .new(dsn_cls.new("https://up@sentry.io/42"), nil, Object.new, true)
    transport = Oxiscope::SentrySplitTransport.new(cfg)

    # 1. Mixed envelope with high sample_rand (dropped upstream, sent to Oxiscope; error untouched).
    tx_item = item_cls.new("transaction", { "event_id" => "tx1" })
    prof_item = item_cls.new("profile", { "profile_id" => "p1" })
    err_item = item_cls.new("event", { "event_id" => "e1" })
    env1 = env_cls.new(
      { dsn: "https://up@sentry.io/42", trace: { "sample_rate" => "0.5", "sample_rand" => "0.4" } },
      [tx_item, prof_item, err_item]
    )
    transport.send_envelope(env1)

    assert_equal 1, sent_oxiscope.length
    assert_equal %w[transaction profile], sent_oxiscope[0].items.map(&:type)
    assert_equal "http://oxikey@oxi.local/1", sent_oxiscope[0].headers[:dsn]
    assert_equal 1, sent_upstream.length
    assert_equal %w[event], sent_upstream[0].items.map(&:type)

    # 2. Low sample_rand keeps upstream transaction AND rewrites trace.sample_rate to effective rate.
    env2 = env_cls.new(
      { dsn: "https://up@sentry.io/42", trace: { "sample_rate" => "0.5", "sample_rand" => "0.01" } },
      [tx_item]
    )
    transport.send_envelope(env2)
    assert_equal 2, sent_upstream.length
    assert_equal %w[transaction], sent_upstream[1].items.map(&:type)
    assert_equal "0.05", sent_upstream[1].headers[:trace]["sample_rate"]

    # 3. Failure reaching Oxiscope is counted and never disturbs primary error delivery.
    fail_oxiscope = true
    env3 = env_cls.new({ dsn: "https://up@sentry.io/42" }, [tx_item, err_item])
    transport.send_envelope(env3)
    assert_equal 3, sent_upstream.length
    assert_equal %w[event], sent_upstream[2].items.map(&:type)
    assert_equal 1, Oxiscope::SentrySplitTransport.stats[:failed]
    assert_equal 1, Oxiscope::SentrySplitTransport.stats[:dropped]
    assert_equal 2, Oxiscope::SentrySplitTransport.stats[:sent]
  end

  def test_opt_in_capture_flags_thresholds_and_otel_tags
    cfg = Oxiscope.config
    refute cfg.capture_partials
    refute cfg.capture_collections
    refute cfg.capture_layouts
    refute cfg.capture_instantiation
    refute cfg.capture_middleware
    assert_equal 0.0, cfg.partial_threshold_ms
    assert_equal 0.0, cfg.collection_threshold_ms
    assert_equal 0.0, cfg.layout_threshold_ms
    assert_equal 0.0, cfg.instantiation_threshold_ms
    assert_equal 0.0, cfg.middleware_threshold_ms

    env_keys = %w[
      OXISCOPE_CAPTURE_PARTIALS
      OXISCOPE_CAPTURE_COLLECTIONS
      OXISCOPE_CAPTURE_LAYOUTS
      OXISCOPE_CAPTURE_INSTANTIATION
      OXISCOPE_CAPTURE_MIDDLEWARE
      OXISCOPE_PARTIAL_THRESHOLD_MS
      OXISCOPE_COLLECTION_THRESHOLD_MS
      OXISCOPE_LAYOUT_THRESHOLD_MS
      OXISCOPE_INSTANTIATION_THRESHOLD_MS
      OXISCOPE_MIDDLEWARE_THRESHOLD_MS
    ]
    saved = env_keys.to_h { |k| [k, ENV[k]] }
    ENV["OXISCOPE_CAPTURE_PARTIALS"] = "true"
    ENV["OXISCOPE_CAPTURE_COLLECTIONS"] = "1"
    ENV["OXISCOPE_CAPTURE_LAYOUTS"] = "yes"
    ENV["OXISCOPE_CAPTURE_INSTANTIATION"] = "on"
    ENV["OXISCOPE_CAPTURE_MIDDLEWARE"] = "true"
    ENV["OXISCOPE_PARTIAL_THRESHOLD_MS"] = "1.5"
    ENV["OXISCOPE_COLLECTION_THRESHOLD_MS"] = "2.25"
    ENV["OXISCOPE_LAYOUT_THRESHOLD_MS"] = "0.5"
    ENV["OXISCOPE_INSTANTIATION_THRESHOLD_MS"] = "3.0"
    ENV["OXISCOPE_MIDDLEWARE_THRESHOLD_MS"] = "-4.0"

    Oxiscope.reset!
    cfg = Oxiscope.config
    assert cfg.capture_partials
    assert cfg.capture_collections
    assert cfg.capture_layouts
    assert cfg.capture_instantiation
    assert cfg.capture_middleware
    assert_equal 1.5, cfg.partial_threshold_ms
    assert_equal 2.25, cfg.collection_threshold_ms
    assert_equal 0.5, cfg.layout_threshold_ms
    assert_equal 3.0, cfg.instantiation_threshold_ms
    assert_equal 0.0, cfg.middleware_threshold_ms

    proc = Oxiscope::OtelSpanProcessor.new
    orm_span = FakeOtelSpan.new(name: "User instantiation")
    proc.on_start(orm_span, nil)
    assert_equal "db", orm_span.attributes["oxiscope.category"]
    refute orm_span.attributes.key?("code.stacktrace")

    view_span = FakeOtelSpan.new(name: "render_partial.action_view")
    proc.on_start(view_span, nil)
    assert_equal "view", view_span.attributes["oxiscope.category"]
  ensure
    saved&.each { |k, v| ENV[k] = v }
  end
end
