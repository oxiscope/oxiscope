# frozen_string_literal: true

require_relative "lib/oxiscope/rails/version"

Gem::Specification.new do |spec|
  spec.name = "oxiscope-rails"
  spec.version = Oxiscope::Rails::VERSION
  spec.authors = ["Oxiscope Contributors"]
  spec.summary = "Rails integration for oxiscope (Railtie, ActiveRecord SQL/ORM hooks, Rails.event trace correlation)"
  spec.description = "Plugs into existing OpenTelemetry or Sentry SDKs in Rails apps to emit canonical Oxiscope semantic attributes without vendor lock-in."
  spec.homepage = "https://github.com/oxiscope/oxiscope"
  spec.license = "Apache-2.0"
  spec.required_ruby_version = ">= 3.1"

  spec.metadata = {
    "homepage_uri" => spec.homepage,
    "source_code_uri" => "https://github.com/oxiscope/oxiscope/tree/main/sdks/ruby/oxiscope-rails",
    "changelog_uri" => "https://github.com/oxiscope/oxiscope/blob/main/CHANGELOG.md",
    "bug_tracker_uri" => "https://github.com/oxiscope/oxiscope/issues",
    "rubygems_mfa_required" => "true"
  }

  spec.files = Dir["lib/**/*.rb", "README.md"]
  spec.require_paths = ["lib"]

  spec.add_dependency "oxiscope", "~> #{Oxiscope::Rails::VERSION}"
end
