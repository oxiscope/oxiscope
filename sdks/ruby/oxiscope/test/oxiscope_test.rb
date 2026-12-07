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

    # 4. 1-arg callable sees indifferent headers (`headers.dig("trace", "sample_rate")`).
    seen_one_arg = nil
    Oxiscope.configure do |c|
      c.upstream_traces_sample_rate = lambda do |headers|
        seen_one_arg = headers.dig("trace", "sample_rate")
        0.5 * seen_one_arg.to_f
      end
    end
    fail_oxiscope = false
    env4 = env_cls.new(
      { dsn: "https://up@sentry.io/42", trace: { "sample_rate" => "0.5", "sample_rand" => "0.1" } },
      [tx_item]
    )
    transport.send_envelope(env4)
    assert_equal "0.5", seen_one_arg
    assert_equal 4, sent_upstream.length
    assert_equal "0.25", sent_upstream[3].headers[:trace]["sample_rate"]

    # 5. 2-arg callable sees transaction with Symbol/String-indifferent dig, array steps, and JSON string payload.
    seen_calls = []
    Oxiscope.configure do |c|
      c.upstream_traces_sample_rate = lambda do |headers, transaction|
        op = transaction.dig("contexts", "trace", "op")
        seen_calls << {
          op: op,
          sym_op: transaction.dig(:contexts, :trace, :op),
          route: transaction.dig("contexts", "trace", "data", "http.route"),
          span_op: transaction.dig("spans", 0, "op"),
          tx_name: transaction["transaction"]
        }
        next 0.0 if op == "queue.process"

        sdk_rate = headers.dig("trace", "sample_rate")
        sdk_rate ? sdk_rate.to_f * 0.0001 : 0.0
      end
    end

    job_tx = item_cls.new(
      "transaction",
      {
        transaction: "HardWorker",
        contexts: { trace: { op: "queue.process", data: { "http.route" => "/jobs" } } },
        spans: [{ op: "db.sql.active_record" }]
      }
    )
    transport.send_envelope(env_cls.new({ dsn: "https://up@sentry.io/42", trace: { "sample_rate" => "1.0", "sample_rand" => "0.00001" } }, [job_tx]))
    assert_equal 4, sent_upstream.length
    assert_equal({ op: "queue.process", sym_op: "queue.process", route: "/jobs", span_op: "db.sql.active_record", tx_name: "HardWorker" }, seen_calls.last)

    web_tx_json = item_cls.new(
      "transaction",
      '{"transaction":"OrdersController#index","contexts":{"trace":{"op":"http.server","data":{"http.route":"/orders"}}}}'
    )
    transport.send_envelope(env_cls.new({ dsn: "https://up@sentry.io/42", trace: { "sample_rate" => "0.5", "sample_rand" => "0.00001" } }, [web_tx_json]))
    assert_equal 5, sent_upstream.length
    assert_equal "0.00005", sent_upstream[4].headers[:trace]["sample_rate"]

    # Transaction-less APM span envelope defaults transaction to `{}` instead of nil.
    span_only = item_cls.new("span", { op: "http.client" })
    transport.send_envelope(env_cls.new({ dsn: "https://up@sentry.io/42", trace: { "sample_rate" => "1.0", "sample_rand" => "0.0" } }, [span_only]))
    assert_nil seen_calls.last[:op]

    # 6. `Oxiscope.split_traces_sampler(primary:, oxiscope:)` preserves primary independently of parent baggage & Oxiscope rate.
    assert_raises(ArgumentError) { Oxiscope.split_traces_sampler(primary: "invalid", oxiscope: 1.0) }
    assert_raises(ArgumentError) { Oxiscope.split_traces_sampler(primary: 0.1, oxiscope: :bad) }

    sampler = Oxiscope.split_traces_sampler(
      primary: lambda { |ctx|
        op = ctx.dig(:transaction_context, :op)
        op == "queue.process" ? 0.0 : 0.05
      },
      oxiscope: 1.0
    )
    assert_kind_of Proc, sampler

    # Fallback to primary rate when Oxiscope is disabled.
    Oxiscope.configure { |c| c.enabled = false }
    assert_equal 0.05, sampler.call(transaction_context: { op: "http.server", data: {}, span_id: "sp_disabled" })
    assert_equal 0.0, sampler.call(transaction_context: { op: "queue.process", data: {}, span_id: "sp_disabled_job" })

    Oxiscope.configure do |c|
      c.enabled = true
      c.dsn = "http://oxikey@oxi.local/1"
    end

    # Continued child job with parent head baggage `sample_rate: "0.05"` and `sample_rand: "0.02"`:
    # Oxiscope rate (1.0) > primary rate (0.0), so combined = 1.0, Oxiscope gets sample_rate="1.0", upstream drops it.
    job_data = {}
    assert_equal 1.0, sampler.call(transaction_context: { op: "queue.process", span_id: "job_span_1", data: job_data })
    assert_equal 0.0, job_data[Oxiscope::SPLIT_PRIMARY_RATE_KEY]
    assert_equal 1.0, job_data[Oxiscope::SPLIT_OXISCOPE_RATE_KEY]

    job_payload = {
      transaction: "CheckoutJob",
      contexts: { trace: { span_id: "job_span_1", op: "queue.process", data: job_data } }
    }
    sent_oxiscope_before = sent_oxiscope.length
    sent_upstream_before = sent_upstream.length
    transport.send_envelope(
      env_cls.new(
        { dsn: "https://up@sentry.io/42", trace: { "sample_rate" => "0.05", "sample_rand" => "0.02", "transaction" => "POST /checkout" } },
        [item_cls.new("transaction", job_payload)]
      )
    )
    assert_equal sent_oxiscope_before + 1, sent_oxiscope.length
    assert_equal "1.0", sent_oxiscope.last.headers[:trace]["sample_rate"]
    assert_equal sent_upstream_before, sent_upstream.length
    refute job_data.key?(Oxiscope::SPLIT_PRIMARY_RATE_KEY)
    refute job_data.key?(Oxiscope::SPLIT_OXISCOPE_RATE_KEY)

    # Heterogeneous rates where primary > oxiscope (primary=0.5, oxiscope=0.1) and sample_rand=0.25:
    # Primary receives transaction (sample_rate="0.5"), Oxiscope leg drops it cleanly!
    asymmetric = Oxiscope.split_traces_sampler(primary: 0.5, oxiscope: 0.1)
    web_data = {}
    assert_equal 0.5, asymmetric.call(transaction_context: { op: "http.server", span_id: "web_span_asym", data: web_data })
    sent_oxiscope_before = sent_oxiscope.length
    sent_upstream_before = sent_upstream.length
    transport.send_envelope(
      env_cls.new(
        { dsn: "https://up@sentry.io/42", trace: { "sample_rate" => "0.5", "sample_rand" => "0.25" } },
        [item_cls.new("transaction", { contexts: { trace: { span_id: "web_span_asym", data: web_data } } })]
      )
    )
    assert_equal sent_oxiscope_before, sent_oxiscope.length
    assert_equal sent_upstream_before + 1, sent_upstream.length
    assert_equal "0.5", sent_upstream.last.headers[:trace]["sample_rate"]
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

  def with_mock_http_server
    require "socket"
    require "stringio"
    server = TCPServer.new("127.0.0.1", 0)
    port = server.addr[1]
    requests = []
    mutex = Mutex.new
    running = true
    slow_delay = 0.0

    thread = Thread.new do
      while running
        begin
          sock = server.accept_nonblock
        rescue IO::WaitReadable, Errno::EAGAIN
          break unless running

          begin
            IO.select([server], nil, nil, 0.02)
          rescue IOError, Errno::EBADF
            break
          end
          next
        rescue IOError, Errno::EBADF
          break
        end

        begin
          request_line = sock.gets("\r\n")
          next unless request_line

          method, target, = request_line.split(" ", 3)
          headers = {}
          while (line = sock.gets("\r\n")) && line != "\r\n"
            k, v = line.split(":", 2)
            headers[k.strip.downcase] = v.to_s.strip if k
          end
          len = headers["content-length"].to_i
          body = len > 0 ? sock.read(len) : ""
          mutex.synchronize { requests << { method: method, path: target, headers: headers, body: body } }

          sleep(slow_delay) if slow_delay > 0

          status, ctype, resp_body = yield(method, target, headers, body)
          reason = status == 200 ? "OK" : (status == 401 ? "Unauthorized" : "Not Found")
          sock.write("HTTP/1.1 #{status} #{reason}\r\nContent-Type: #{ctype}\r\nContent-Length: #{resp_body.bytesize}\r\nConnection: close\r\n\r\n#{resp_body}")
        ensure
          sock.close unless sock.closed?
        end
      end
    end

    yield_api = Struct.new(:url, :requests, :set_delay).new(
      "http://127.0.0.1:#{port}",
      requests,
      ->(d) { slow_delay = d }
    )
    [yield_api, -> { running = false; server.close rescue nil; thread.join(1) }]
  end

  def test_web_rack_dashboard_proxy_prefix_redaction_csrf_and_fail_closed
    require "stringio"
    srv, stop = with_mock_http_server do |method, target, headers, body|
      if target == "/ui/"
        [200, "text/html; charset=utf-8", %(<!doctype html><html><head><link rel="manifest" href="/ui/manifest.webmanifest"><script id="nsh-app">{"wasm":"/ui/nsh.wasm","base":"/ui/"}</script></head><body>OK</body></html>)]
      elsif target == "/ui/nsh.wasm"
        [200, "application/wasm", "\0asm"]
      elsif target.start_with?("/api/v1/projects")
        if headers["authorization"] == "Bearer secret-tok"
          [200, "application/json", '{"items":[{"id":1,"slug":"default","name":"Default","ingest_key":"super-secret-ingest"}]}']
        else
          [401, "application/json", '{"error":"unauthorized"}']
        end
      elsif method == "PATCH" && target == "/api/v1/issues/iss_1"
        [200, "application/json", body]
      else
        [404, "application/json", '{"error":"not found"}']
      end
    end

    web_ro = Oxiscope::Web.new(url: srv.url, api_token: "secret-tok")

    # 1. Production guard refuses unmounted `/` without explicit opt-in
    prev_rack_env = ENV["RACK_ENV"]
    ENV["RACK_ENV"] = "production"
    status, = web_ro.call("REQUEST_METHOD" => "GET", "SCRIPT_NAME" => "", "PATH_INFO" => "/")
    assert_equal 403, status
    ENV["RACK_ENV"] = prev_rack_env

    # 2. Mounted index rewrites `/ui/` and injects safe `#nsh-params`
    st, hdrs, body = web_ro.call("REQUEST_METHOD" => "GET", "SCRIPT_NAME" => "/oxiscope", "PATH_INFO" => "/")
    assert_equal 200, st
    html = body.join
    assert_includes html, 'href="/oxiscope/ui/manifest.webmanifest"'
    assert_includes html, '"base":"/oxiscope/ui/"'
    assert_includes html, '<script type="application/json" id="nsh-params">{"apiBase":"/oxiscope","proxyAuth":true,"allowWrites":false}</script>'
    assert_equal "no-store", hdrs["cache-control"]
    assert_equal "SAMEORIGIN", hdrs["x-frame-options"]

    # 3. Asset proxy + traversal block
    st_wasm, wasm_hdrs, wasm_body = web_ro.call("REQUEST_METHOD" => "GET", "SCRIPT_NAME" => "/oxiscope", "PATH_INFO" => "/ui/nsh.wasm")
    assert_equal 200, st_wasm
    assert_equal "application/wasm", wasm_hdrs["content-type"]
    assert_equal "\0asm", wasm_body.join

    st_trav, = web_ro.call("REQUEST_METHOD" => "GET", "SCRIPT_NAME" => "/oxiscope", "PATH_INFO" => "/ui/..%2fsecret")
    assert_equal 400, st_trav

    # 4. Read-only API allow-list attaches bearer token server-side & strips ingest_key
    st_proj, _, proj_body = web_ro.call("REQUEST_METHOD" => "GET", "SCRIPT_NAME" => "/oxiscope", "PATH_INFO" => "/api/v1/projects")
    assert_equal 200, st_proj
    refute_includes proj_body.join, "super-secret-ingest"

    # 5. Disallowed /mcp, ingest routes, and non-enabled writes
    %w[/mcp /v1/traces /api/1/envelope/ /api/v1/unknown].each do |blocked|
      st_blk, = web_ro.call("REQUEST_METHOD" => "GET", "SCRIPT_NAME" => "/oxiscope", "PATH_INFO" => blocked)
      assert_equal 404, st_blk
    end
    st_post_proj, = web_ro.call("REQUEST_METHOD" => "POST", "SCRIPT_NAME" => "/oxiscope", "PATH_INFO" => "/api/v1/projects")
    assert_equal 404, st_post_proj

    st_write_denied, = web_ro.call(
      "REQUEST_METHOD" => "PATCH",
      "SCRIPT_NAME" => "/oxiscope",
      "PATH_INFO" => "/api/v1/issues/iss_1",
      "CONTENT_TYPE" => "application/json",
      "rack.input" => StringIO.new('{"status":"resolved"}')
    )
    assert_equal 403, st_write_denied

    # 6. allow_writes checks Origin/Sec-Fetch-Site/JSON and forwards when valid
    web_rw = Oxiscope::Web.new(url: srv.url, api_token: "secret-tok", allow_writes: true)
    st_csrf, = web_rw.call(
      "REQUEST_METHOD" => "PATCH",
      "SCRIPT_NAME" => "/oxiscope",
      "PATH_INFO" => "/api/v1/issues/iss_1",
      "CONTENT_TYPE" => "application/json",
      "HTTP_ORIGIN" => "https://evil.example",
      "HTTP_HOST" => "app.example.com",
      "rack.input" => StringIO.new('{"status":"resolved"}')
    )
    assert_equal 403, st_csrf

    st_ok_rw, _, ok_rw_body = web_rw.call(
      "REQUEST_METHOD" => "PATCH",
      "SCRIPT_NAME" => "/oxiscope",
      "PATH_INFO" => "/api/v1/issues/iss_1",
      "CONTENT_TYPE" => "application/json",
      "HTTP_SEC_FETCH_SITE" => "same-origin",
      "HTTP_ORIGIN" => "https://app.example.com",
      "HTTP_HOST" => "app.example.com",
      "rack.input" => StringIO.new('{"status":"resolved"}')
    )
    assert_equal 200, st_ok_rw
    assert_includes ok_rw_body.join, "resolved"

    # 7. Unreachable / timed-out upstream fails gracefully with 503 without leaking token
    web_down = Oxiscope::Web.new(url: "http://127.0.0.1:1", api_token: "secret-tok", open_timeout: 0.2, read_timeout: 0.2)
    st_down_html, _, down_html = web_down.call("REQUEST_METHOD" => "GET", "SCRIPT_NAME" => "/oxiscope", "PATH_INFO" => "/")
    assert_equal 503, st_down_html
    refute_includes down_html.join, "secret-tok"
    st_down_api, _, down_api = web_down.call("REQUEST_METHOD" => "GET", "SCRIPT_NAME" => "/oxiscope", "PATH_INFO" => "/api/v1/projects")
    assert_equal 503, st_down_api
    assert_includes down_api.join, "upstream_unavailable"
  ensure
    ENV["RACK_ENV"] = prev_rack_env if defined?(prev_rack_env)
    stop&.call
  end

  def test_config_derives_url_from_dsn_when_oxiscope_url_unset
    saved_url = ENV["OXISCOPE_URL"]
    saved_dsn = ENV["OXISCOPE_DSN"]
    ENV.delete("OXISCOPE_URL")
    ENV["OXISCOPE_DSN"] = "http://ingestkey@oxiscope.internal:8080/1"
    Oxiscope.reset!
    assert_equal "http://oxiscope.internal:8080", Oxiscope.config.url
  ensure
    saved_url ? ENV["OXISCOPE_URL"] = saved_url : ENV.delete("OXISCOPE_URL")
    saved_dsn ? ENV["OXISCOPE_DSN"] = saved_dsn : ENV.delete("OXISCOPE_DSN")
    Oxiscope.reset!
  end
end
