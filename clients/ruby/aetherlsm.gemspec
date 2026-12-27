# frozen_string_literal: true

Gem::Specification.new do |spec|
  spec.name          = "aetherlsm"
  spec.version       = "5.1.0"
  spec.authors       = ["AetherLSM Contributors"]
  spec.summary       = "Ruby client for AetherLSM — hardware-accelerated, S3-tiered LSM storage engine"
  spec.description   = "Zero-dependency Fiddle bindings for AetherLSM with block-scoped DB/Snapshot/Iterator APIs, merge operators, rollups, and S3 infinite storage."
  spec.required_ruby_version = ">= 3.0"
  spec.files         = Dir["lib/**/*.rb", "README.md"]
  spec.require_paths = ["lib"]
end
