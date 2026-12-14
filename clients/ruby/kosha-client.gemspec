# frozen_string_literal: true

require_relative "lib/kosha/version"

Gem::Specification.new do |spec|
  spec.name = "kosha-client"
  spec.version = Kosha::VERSION
  spec.authors = ["DecoverAI"]
  spec.email = ["engineering@decoverai.com"]

  spec.summary = "Official Ruby SDK for Kosha (BM25, kNN, and hybrid search)"
  spec.description = "Zero-dependency Ruby client for the Kosha search engine /v1 HTTP API, implementing the shared Kosha SDK contract and normative retry policy."
  spec.homepage = "https://github.com/decover-tech/kosha"
  spec.license = "Apache-2.0"
  spec.required_ruby_version = ">= 3.1"

  spec.metadata["homepage_uri"] = spec.homepage
  spec.metadata["source_code_uri"] = "https://github.com/decover-tech/kosha/tree/main/clients/ruby"
  spec.metadata["changelog_uri"] = "https://github.com/decover-tech/kosha/blob/main/clients/ruby/CHANGELOG.md"
  spec.metadata["bug_tracker_uri"] = "https://github.com/decover-tech/kosha/issues"

  spec.files = Dir.glob("lib/**/*.rb").sort + %w[README.md CHANGELOG.md]
  spec.require_paths = ["lib"]
end
