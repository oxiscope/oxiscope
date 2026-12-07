# frozen_string_literal: true

require_relative "lib/oxiscope/version"

Gem::Specification.new do |spec|
  spec.name = "oxiscope"
  spec.version = Oxiscope::VERSION
  spec.authors = ["Oxiscope Contributors"]
  spec.summary = "Thin Ruby telemetry enricher for Oxiscope (clean in-app stacks, GC allocations, Rack, Sidekiq & GraphQL)"
  spec.description = "Framework-free Ruby telemetry enricher that plugs into OpenTelemetry or Sentry SDKs to emit canonical Oxiscope semantic attributes without vendor lock-in."
  spec.homepage = "https://github.com/oxiscope/oxiscope"
  spec.license = "Apache-2.0"
  spec.required_ruby_version = ">= 3.1"

  spec.metadata = {
    "homepage_uri" => spec.homepage,
    "source_code_uri" => "https://github.com/oxiscope/oxiscope/tree/main/sdks/ruby/oxiscope",
    "changelog_uri" => "https://github.com/oxiscope/oxiscope/blob/main/CHANGELOG.md",
    "bug_tracker_uri" => "https://github.com/oxiscope/oxiscope/issues",
    "rubygems_mfa_required" => "true"
  }

  spec.files = Dir["lib/**/*.rb", "ext/**/*.{c,h,rb}"] + ["README.md"]
  spec.extensions = ["ext/oxiscope_native/extconf.rb"]
  spec.require_paths = ["lib"]
end
