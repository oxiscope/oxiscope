# frozen_string_literal: true

require "cgi"
require "json"
require "net/http"
require "uri"

module Oxiscope
  # Mountable, read-only-by-default Rack dashboard proxy for Oxiscope.
  # Keeps the Oxiscope server private while letting host applications reuse their
  # own authentication and authorization (e.g. Devise/warden `authenticate :user`
  # in Rails, or Rack/Sinatra/Hanami middleware).
  class Web
    MAX_WRITE_BODY_BYTES = 16_384

    READ_EXACT_PATHS = %w[
      /api/v1/capabilities
      /api/v1/queue
      /api/v1/diagnose
      /api/v1/projects
      /api/v1/issues
      /api/v1/logs
      /api/v1/logs/patterns
      /api/v1/logs/stats
      /api/v1/apm/endpoints
      /api/v1/apm/endpoints/detail
      /api/v1/apm/endpoints/trace-node
      /api/v1/apm/n-plus-one
      /api/v1/apm/trends
      /api/v1/deploys
      /api/v1/releases
      /api/v1/monitors
    ].freeze

    READ_PARAM_PATTERNS = [
      %r{\A/api/v1/issues/([^/]+)\z},
      %r{\A/api/v1/issues/([^/]+)/context\z},
      %r{\A/api/v1/events/([^/]+)\z},
      %r{\A/api/v1/apm/traces/([^/]+)\z}
    ].freeze

    WRITE_PARAM_PATTERNS = [
      %r{\A/api/v1/issues/([^/]+)\z},
      %r{\A/api/v1/issues/([^/]+)/status\z}
    ].freeze

    def self.call(env)
      new.call(env)
    end

    def initialize(
      url: nil,
      api_token: nil,
      allow_writes: nil,
      open_timeout: 2.0,
      read_timeout: 5.0,
      allow_unmounted_in_production: false,
      authorize: nil
    )
      @explicit_url = url
      @explicit_api_token = api_token
      @explicit_allow_writes = allow_writes
      @open_timeout = open_timeout.to_f
      @read_timeout = read_timeout.to_f
      @allow_unmounted_in_production = !!allow_unmounted_in_production
      @authorize = authorize
    end

    def call(env)
      script_name = normalize_mount_prefix(env["SCRIPT_NAME"].to_s)
      if production_env? && script_name.empty? && !allow_unmounted?
        return error_response(
          403,
          "Oxiscope::Web refuses to run unmounted at '/' in production. Mount it behind host authentication (e.g. `mount Oxiscope::Web => '/oxiscope'`), or pass `allow_unmounted_in_production: true`.",
          html: wants_html?(env)
        )
      end

      if @authorize && !@authorize.call(env)
        return json_error(403, "forbidden", "Forbidden")
      end

      method = env["REQUEST_METHOD"].to_s.upcase
      path_info = env["PATH_INFO"].to_s
      path_info = "/#{path_info}" unless path_info.empty? || path_info.start_with?("/")

      if path_info.empty? || path_info == "/"
        return method_not_allowed unless %w[GET HEAD].include?(method)

        return serve_dashboard_index(script_name, head_only: method == "HEAD")
      end

      if path_info.start_with?("/ui/")
        return method_not_allowed unless %w[GET HEAD].include?(method)

        rel = validate_ui_asset_path(path_info.delete_prefix("/ui/"))
        return json_error(400, "invalid_request", "invalid ui asset path") unless rel

        return proxy_ui_asset(rel, env, head_only: method == "HEAD")
      end

      if write_route?(method, path_info)
        return handle_write_api(method, path_info, env)
      end

      if read_route?(method, path_info)
        return handle_read_api(method, path_info, env, head_only: method == "HEAD")
      end

      json_error(404, "not_found", "not found")
    end

    private

    def allow_writes?
      @explicit_allow_writes.nil? ? ::Oxiscope.config.web_allow_writes : !!@explicit_allow_writes
    end

    def allow_unmounted?
      @allow_unmounted_in_production || ENV["OXISCOPE_WEB_ALLOW_UNMOUNTED"] == "true"
    end

    def production_env?
      return true if ENV["RACK_ENV"] == "production" || ENV["RAILS_ENV"] == "production"
      return true if defined?(::Rails) && ::Rails.respond_to?(:env) && ::Rails.env.respond_to?(:production?) && ::Rails.env.production?

      false
    end

    def resolved_url
      raw = (@explicit_url || ::Oxiscope.config.url).to_s.strip.sub(%r{/+\z}, "")
      return nil if raw.empty?

      uri = URI.parse(raw)
      return nil unless %w[http https].include?(uri.scheme) && uri.host && !uri.host.empty?

      uri
    rescue URI::InvalidURIError
      nil
    end

    def resolved_token
      tok = (@explicit_api_token || ::Oxiscope.config.api_token).to_s.strip
      tok.empty? ? nil : tok
    end

    def normalize_mount_prefix(raw)
      s = raw.to_s.strip.sub(%r{/+\z}, "")
      s.empty? ? "" : (s.start_with?("/") ? s : "/#{s}")
    end

    def wants_html?(env)
      path = env["PATH_INFO"].to_s
      path.empty? || path == "/" || env["HTTP_ACCEPT"].to_s.include?("text/html")
    end

    def validate_ui_asset_path(rel)
      return nil if rel.empty? || rel.include?("\\") || rel.include?("\0")

      decoded = CGI.unescape(rel)
      return nil if decoded.include?("\\") || decoded.include?("\0") || decoded.start_with?("/")

      parts = decoded.split("/", -1)
      return nil if parts.any? { |seg| seg.empty? || seg == "." || seg == ".." }

      rel
    end

    def safe_param_segment?(seg)
      return false if seg.nil? || seg.empty? || seg.include?("\\") || seg.include?("\0")

      decoded = CGI.unescape(seg)
      return false if decoded.empty? || decoded == "." || decoded == ".." || decoded.include?("/") || decoded.include?("\\") || decoded.include?("\0")

      true
    end

    def read_route?(method, path)
      return false unless %w[GET HEAD].include?(method)
      return true if READ_EXACT_PATHS.include?(path)

      READ_PARAM_PATTERNS.any? { |pat| (m = pat.match(path)) && safe_param_segment?(m[1]) }
    end

    def write_route?(method, path)
      return true if method == "PATCH" && (m = WRITE_PARAM_PATTERNS[0].match(path)) && safe_param_segment?(m[1])
      return true if method == "POST" && (m = WRITE_PARAM_PATTERNS[1].match(path)) && safe_param_segment?(m[1])

      false
    end

    def serve_dashboard_index(script_name, head_only:)
      upstream = perform_upstream("GET", "/ui/", extra_headers: { "Accept-Encoding" => "identity" })
      return upstream[:error] if upstream[:error]

      res = upstream[:response]
      code = res.code.to_i
      unless code == 200
        return error_response(code == 401 ? 503 : 502, "Unexpected response from Oxiscope UI (#{code}).", html: true)
      end

      html = res.body.to_s.dup
      html.force_encoding(Encoding::UTF_8)
      unless script_name.empty?
        prefix = "#{script_name}/ui/"
        html.gsub!('"/ui/', "\"#{prefix}")
        html.gsub!("'/ui/", "'#{prefix}")
      end
      html.gsub!(%r{<script[^>]*id=["']nsh-params["'][^>]*>.*?</script>}mi, "")

      params_json = JSON.generate({
        "apiBase" => script_name,
        "proxyAuth" => true,
        "allowWrites" => allow_writes?
      }).gsub("<", "\\u003c").gsub(">", "\\u003e").gsub("&", "\\u0026")
      tag = %(<script type="application/json" id="nsh-params">#{params_json}</script>)

      rewritten = if html.match?(%r{</head>}i)
                    html.sub(%r{</head>}i) { "#{tag}</head>" }
                  else
                    "#{tag}#{html}"
                  end

      headers = {
        "content-type" => "text/html; charset=utf-8",
        "cache-control" => "no-store",
        "x-content-type-options" => "nosniff",
        "x-frame-options" => "SAMEORIGIN",
        "referrer-policy" => "no-referrer"
      }
      [200, headers, head_only ? [] : [rewritten]]
    end

    def proxy_ui_asset(rel, env, head_only:)
      extra = { "Accept-Encoding" => "identity" }
      extra["If-None-Match"] = env["HTTP_IF_NONE_MATCH"] if env["HTTP_IF_NONE_MATCH"]
      upstream = perform_upstream("GET", "/ui/#{rel}", extra_headers: extra)
      return upstream[:error] if upstream[:error]

      res = upstream[:response]
      headers = {
        "x-content-type-options" => "nosniff",
        "cache-control" => res["cache-control"] || "public, max-age=300"
      }
      headers["content-type"] = res["content-type"] if res["content-type"]
      headers["etag"] = res["etag"] if res["etag"]
      body = head_only || res.body.nil? ? [] : [res.body]
      [res.code.to_i, headers, body]
    end

    def handle_read_api(_method, path_info, env, head_only:)
      qs = env["QUERY_STRING"].to_s
      target = qs.empty? ? path_info : "#{path_info}?#{qs}"
      upstream = perform_upstream("GET", target, bearer: true, extra_headers: { "Accept-Encoding" => "identity" })
      return upstream[:error] if upstream[:error]

      res = upstream[:response]
      code = res.code.to_i
      body = res.body.to_s
      if code == 200 && path_info == "/api/v1/projects"
        body = redact_project_keys(body)
      end

      headers = {
        "content-type" => res["content-type"] || "application/json",
        "cache-control" => "no-store",
        "x-content-type-options" => "nosniff"
      }
      [code, headers, head_only ? [] : [body]]
    end

    def handle_write_api(method, path_info, env)
      unless allow_writes?
        return json_error(403, "forbidden", "Issue status updates are disabled (enable `web_allow_writes = true` or `OXISCOPE_WEB_ALLOW_WRITES=true`).")
      end

      unless same_origin_json_request?(env)
        return json_error(403, "forbidden", "Cross-origin or non-JSON mutation rejected.")
      end

      raw_body = read_bounded_body(env)
      return json_error(413, "payload_too_large", "request body too large") if raw_body.nil?

      qs = env["QUERY_STRING"].to_s
      target = qs.empty? ? path_info : "#{path_info}?#{qs}"
      upstream = perform_upstream(
        method,
        target,
        body: raw_body,
        bearer: true,
        extra_headers: { "Content-Type" => "application/json", "Accept-Encoding" => "identity" }
      )
      return upstream[:error] if upstream[:error]

      res = upstream[:response]
      headers = {
        "content-type" => res["content-type"] || "application/json",
        "cache-control" => "no-store",
        "x-content-type-options" => "nosniff"
      }
      [res.code.to_i, headers, [res.body.to_s]]
    end

    def same_origin_json_request?(env)
      ct = env["CONTENT_TYPE"].to_s.downcase
      return false unless ct.start_with?("application/json")

      sec_fetch_site = env["HTTP_SEC_FETCH_SITE"].to_s.strip.downcase
      return false if !sec_fetch_site.empty? && !%w[same-origin none].include?(sec_fetch_site)

      origin = env["HTTP_ORIGIN"].to_s.strip
      if !origin.empty?
        origin_host = begin
          u = URI.parse(origin)
          default_port = (u.scheme == "http" && u.port == 80) || (u.scheme == "https" && u.port == 443)
          u.port && !default_port ? "#{u.host}:#{u.port}" : u.host.to_s
        rescue URI::InvalidURIError
          return false
        end
        req_host = env["HTTP_X_FORWARDED_HOST"].to_s.split(",").first.to_s.strip
        req_host = env["HTTP_HOST"].to_s.strip if req_host.empty?
        return false if req_host.empty? || origin_host.casecmp(req_host) != 0
      end

      true
    end

    def read_bounded_body(env)
      input = env["rack.input"]
      return "" unless input

      input.rewind if input.respond_to?(:rewind)
      chunk = input.read(MAX_WRITE_BODY_BYTES + 1).to_s
      return nil if chunk.bytesize > MAX_WRITE_BODY_BYTES

      chunk
    end

    def redact_project_keys(body)
      parsed = JSON.parse(body)
      if parsed.is_a?(Hash) && parsed["items"].is_a?(Array)
        parsed["items"].each do |item|
          item.delete("ingest_key") if item.is_a?(Hash)
        end
        JSON.generate(parsed)
      else
        body
      end
    rescue JSON::ParserError
      body
    end

    def perform_upstream(method, path_with_query, body: nil, bearer: false, extra_headers: {})
      base_uri = resolved_url
      token = resolved_token
      if base_uri.nil?
        return { error: error_response(503, "Oxiscope URL is not configured (set OXISCOPE_URL or Oxiscope.config.url).", html: path_with_query == "/ui/") }
      end
      if bearer && token.nil?
        return { error: error_response(503, "Oxiscope API token is not configured (set OXISCOPE_API_TOKEN or Oxiscope.config.api_token).", html: false) }
      end

      base_path = base_uri.path.to_s.sub(%r{/+\z}, "")
      full_path = "#{base_path}#{path_with_query}"
      req = case method
            when "GET" then Net::HTTP::Get.new(full_path)
            when "PATCH" then Net::HTTP::Patch.new(full_path)
            when "POST" then Net::HTTP::Post.new(full_path)
            else raise ArgumentError, "Unsupported method: #{method}"
            end
      req["Authorization"] = "Bearer #{token}" if bearer && token
      extra_headers.each { |k, v| req[k] = v }
      req.body = body if body

      http = Net::HTTP.new(base_uri.host, base_uri.port)
      http.use_ssl = (base_uri.scheme == "https")
      http.open_timeout = @open_timeout
      http.read_timeout = @read_timeout
      res = http.start { |conn| conn.request(req) }
      { response: res }
    rescue Timeout::Error, Errno::ECONNREFUSED, Errno::ECONNRESET, Errno::EHOSTUNREACH, SocketError, IOError, OpenSSL::SSL::SSLError => e
      { error: error_response(503, "Oxiscope server unreachable (#{e.class}).", html: path_with_query == "/ui/") }
    end

    def method_not_allowed
      json_error(405, "method_not_allowed", "method not allowed")
    end

    def json_error(status, code, message)
      payload = JSON.generate({ "error" => message, "code" => code, "retryable" => status == 503 })
      [status, { "content-type" => "application/json", "cache-control" => "no-store", "x-content-type-options" => "nosniff" }, [payload]]
    end

    def error_response(status, message, html:)
      return json_error(status, status == 503 ? "upstream_unavailable" : "forbidden", message) unless html

      escaped = CGI.escapeHTML(message.to_s)
      doc = <<~HTML
        <!doctype html>
        <html lang="en">
        <head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Oxiscope Unavailable</title>
        <style>body{margin:0;background:#0b0e14;color:#edf2f7;font-family:-apple-system,BlinkMacSystemFont,sans-serif;display:flex;align-items:center;justify-content:center;min-height:100vh}.card{max-width:520px;background:#121722;border:1px solid #252f42;border-radius:10px;padding:22px}h2{margin:0 0 8px}p{margin:0;color:#8b9bb4;line-height:1.5}</style>
        </head>
        <body><div class="card"><h2>Oxiscope Dashboard Unavailable (#{status})</h2><p>#{escaped}</p></div></body>
        </html>
      HTML
      [status, { "content-type" => "text/html; charset=utf-8", "cache-control" => "no-store", "x-content-type-options" => "nosniff" }, [doc]]
    end
  end
end
