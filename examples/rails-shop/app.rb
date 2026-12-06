# frozen_string_literal: true

require "bundler/setup"
require "active_record"
require "action_controller/railtie"
require "active_job/railtie"
require "sidekiq"
require "sentry-ruby"
require "sentry-rails"
require "sentry-sidekiq"
require "stackprof"
require "tempfile"

require_relative "app/services/tax_signature_calculator"
require_relative "app/services/catalog_pricing_service"
require_relative "app/presenters/order_summary_presenter"

module RailsShop
  class CheckoutGatewayError < StandardError; end
  class WebhookDeliveryError < StandardError; end

  class Application < Rails::Application
    config.eager_load = false
    config.consider_all_requests_local = false
    config.secret_key_base = "oxiscope_rails_shop_example_secret_key_base_0123456789"
    config.hosts.clear
    config.cache_store = :memory_store
    config.logger = Logger.new(File::NULL)
    config.active_job.queue_adapter = :inline
    config.root = __dir__
  end

  def self.boot!(db_path: ENV.fetch("RAILS_DB_PATH") { File.join(Dir.tmpdir, "rails-shop-#{Process.pid}.sqlite3") })
    app = RailsShop::Application.instance
    app.initializer "rails_shop.sentry" do
      Sentry.init do |config|
        config.dsn = ENV.fetch("SENTRY_DSN")
        config.environment = ENV.fetch("RAILS_ENV", "production")
        config.release = ENV.fetch("APP_RELEASE", "rails-shop@1.0.0")
        config.project_root = __dir__
        config.app_dirs_pattern = "(app|lib|app\\.rb)"
        config.traces_sample_rate = 1.0
        config.profiles_sample_rate = 1.0
        config.auto_session_tracking = true
        config.send_default_pii = true
        config.rails.enable_db_query_source = true
        config.rails.db_query_source_threshold_ms = 0
        config.breadcrumbs_logger = [:active_support_logger, :http_logger]
        config.background_worker_threads = 1
        if ENV["CAPTURE_WIRE_PATH"]
          wire_path = ENV["CAPTURE_WIRE_PATH"]
          config.before_send = lambda do |event, _hint|
            File.open(wire_path, "a") { |f| f.puts(JSON.generate(type: "event", payload: event.to_hash)) }
            event
          end
          config.before_send_transaction = lambda do |event, _hint|
            File.open(wire_path, "a") do |f|
              f.puts(JSON.generate(type: "transaction", payload: event.to_hash))
              f.puts(JSON.generate(type: "profile", payload: event.profile)) if event.profile
            end
            event
          end
        end
      end
      if ENV["REDIS_URL"]
        Sidekiq.configure_client do |sc|
          sc.redis = { url: ENV["REDIS_URL"] }
        end
      end
    end

    ActiveRecord::Base.establish_connection(adapter: "sqlite3", database: db_path)
    ActiveRecord::Schema.define do
      create_table :products, force: true do |t|
        t.string :sku, null: false
        t.string :name, null: false
        t.integer :price_cents, null: false
      end
      create_table :orders, force: true do |t|
        t.string :status, null: false
        t.integer :total_cents, null: false
      end
      create_table :line_items, force: true do |t|
        t.integer :order_id, null: false
        t.integer :product_id, null: false
        t.integer :qty, null: false
      end
    end

    seed!
    app.initialize!
    @sql_backtrace_subscribed ||= begin
      root_prefix = "#{__dir__}/"
      ActiveSupport::Notifications.subscribe("sql.active_record") do |*args|
        payload = args.last
        next if payload.is_a?(Hash) && payload[:name] == "SCHEMA"

        frames = []
        caller_locations(2, 60)&.each do |loc|
          abs = loc.absolute_path || loc.path.to_s
          next unless abs.start_with?(root_prefix)
          rel = abs.delete_prefix(root_prefix)
          next if rel.start_with?("vendor/") || rel == "verify_e2e.rb" || rel == "seed_poc_demo.rb"

          frames << "#{rel}:#{loc.lineno}:in `#{loc.base_label}'"
          break if frames.length >= 8
        end
        next if frames.empty?

        spans = Sentry.get_current_scope&.get_transaction&.span_recorder&.spans
        span = spans&.reverse_each&.find { |s| s.op == "db.sql.active_record" }
        if span
          span.set_data("call_stack", frames)
          span.set_data("code.stacktrace", frames.join("\n"))
        end
      end
      true
    end
    define_routes!(app)
    app
  end

  def self.seed!
    1.upto(20) do |i|
      Product.create!(sku: "SKU-#{i}", name: "Widget #{i}", price_cents: 1000 + i * 50)
    end
    order = Order.create!(status: "open", total_cents: 15_000)
    1.upto(15) do |i|
      LineItem.create!(order_id: order.id, product_id: i, qty: 1)
    end
  end

  def self.define_routes!(app)
    app.routes.draw do
      get "/api/products", to: "products#index"
      get "/orders/:id", to: "orders#show"
      post "/checkouts", to: "checkouts#create"
      get "/reports/heavy", to: "reports#heavy"
      post "/graphql", to: "graphql#execute"
    end
  end
end

class Product < ActiveRecord::Base; end
class Order < ActiveRecord::Base
  has_many :line_items
end
class LineItem < ActiveRecord::Base; end

class OrderSyncJob < ActiveJob::Base
  def perform(order_id)
    order = Order.find(order_id)
    order.update!(status: "synced")
  end
end

class OrderFulfillmentWorker
  include Sidekiq::Job
  sidekiq_options retry: 0

  def perform(order_id)
    order = Order.find(order_id)
    Sentry.with_child_span(op: "http.client", description: "POST https://shipping.example.test/dispatch") do
      sleep 0.004
    end
    order.update!(status: "fulfilled")
  end
end

class FailingWebhookWorker
  include Sidekiq::Job
  sidekiq_options retry: 0

  def perform(_order_id)
    raise RailsShop::WebhookDeliveryError, "merchant webhook 502 bad gateway"
  end
end

class NightlySettlementCronWorker
  include Sidekiq::Job
  sidekiq_options retry: 0

  def perform
    monitor_config = Sentry::Cron::MonitorConfig.from_crontab("0 2 * * *")
    check_in_id = Sentry.capture_check_in("nightly-settlement", :in_progress, monitor_config: monitor_config)
    Order.where(status: "fulfilled").count
    Sentry.capture_check_in("nightly-settlement", :ok, check_in_id: check_in_id, duration: 0.025, monitor_config: monitor_config)
  end
end

class ProductsController < ActionController::Base
  def index
    products = Rails.cache.fetch("products:all", expires_in: 60.seconds) do
      Product.order(:id).limit(20).to_a.map { |p| { id: p.id, name: p.name, price_cents: p.price_cents } }
    end
    render json: { products: products }
  end
end

class OrdersController < ActionController::Base
  def show
    @order = Order.find(params[:id])
    # Deliberate N+1 bug routed through presenter + service layers so Oxiscope
    # captures multi-frame SQL backtraces AND StackProf CPU flamegraphs.
    summary = OrderSummaryPresenter.new.present(@order)
    @items = summary[:items]
    @signature = summary[:signature]
    render inline: "<% sleep 0.003 %><%= @order.id %>[<%= @signature %>]:<% @items.each do |i| %><%= i[:name] %>(<%= i[:qty] %>),<% end %>"
  end
end

class CheckoutsController < ActionController::Base
  skip_forgery_protection

  def create
    ActiveRecord::Base.transaction do
      @order = Order.create!(status: "pending", total_cents: 2500)
      Sentry.with_child_span(op: "http.client", description: "POST https://pay.example.test/charge") do
        sleep 0.015
      end
      if params[:fail].to_s == "1"
        raise RailsShop::CheckoutGatewayError, "payment gateway 504 timeout"
      end
      @order.update!(status: "paid")
    end
    render json: { order_id: @order.id, status: @order.status }
  end
end

class ReportsController < ActionController::Base
  def heavy
    rows = []
    ActiveRecord::Base.uncached do
      120.times do |i|
        p = Product.find((i % 20) + 1)
        rows << "#{p.sku}:#{p.name}:#{'x' * 120}"
      end
    end
    TaxSignatureCalculator.new.compute_digest(order_id: 0, total_cents: rows.size, iterations: 85_000)
    Sentry.set_tags(report_batch: "heavy", payload_pad: "p" * 2048)
    render json: { count: rows.size }
  end
end

class GraphqlController < ActionController::Base
  skip_forgery_protection

  def execute
    payload = request.raw_post.to_s.empty? ? {} : JSON.parse(request.raw_post)
    query_str = payload["query"].to_s
    op_name = payload["operationName"].to_s
    slow = payload.dig("variables", "slow") == true

    Sentry.with_child_span(op: "http.middleware", description: "Rack::Runtime") do
      Sentry.with_child_span(op: "http.middleware", description: "Rack::ETag") do
        Sentry.with_child_span(op: "http.middleware", description: "Rack::Attack") do
          Sentry.with_child_span(op: "graphql.execute", description: "graphql.execute") do
            Sentry.with_child_span(op: "graphql.parse", description: "graphql.parse") do |sp|
              sp&.set_data("graphql.document", query_str)
            end
            if !op_name.empty?
              Sentry.with_child_span(
                op: "graphql.execute_query",
                description: "graphql.execute_query: #{op_name}"
              ) do
                if slow
                  ActiveRecord::Base.uncached do
                    Order.find(1).line_items.each { |li| CatalogPricingService.new.line_item_payload(li) }
                  end
                  sleep 0.035
                else
                  Product.limit(3).pluck(:id)
                end
              end
            else
              Product.limit(2).pluck(:id)
            end
          end
        end
      end
    end

    render json: { data: { ok: true, slow: slow } }
  end
end
