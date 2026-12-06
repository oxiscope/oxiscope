# frozen_string_literal: true

require_relative "lib/oxiscope/rails/version"

Gem::Specification.new do |spec|
  spec.name = "oxiscope-rails"
  spec.version = Oxiscope::Rails::VERSION
  spec.authors = ["Oxiscope Contributors"]
  spec.summary = "Thin Rails/Ruby telemetry enricher for Oxiscope (clean SQL stacks, GC allocations, ORM & GraphQL hints)"
  spec.description = "Plugs into existing OpenTelemetry or Sentry SDKs to emit canonical Oxiscope semantic attributes without vendor lock-in."
  spec.homepage = "https://github.com/oxiscope/oxiscope"
  spec.license = "Apache-2.0"
  spec.required_ruby_version = ">= 3.1"

  spec.files = Dir["lib/**/*.rb", "README.md"]
  spec.require_paths = ["lib"]
end
