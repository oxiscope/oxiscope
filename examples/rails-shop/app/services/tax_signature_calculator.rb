# frozen_string_literal: true

require "digest"

class TaxSignatureCalculator
  # Runs deterministic Ruby + SHA256 CPU work (~60ms) so StackProf (101Hz) reliably records
  # samples directly inside TaxSignatureCalculator#compute_digest when profiling.
  def compute_digest(order_id:, total_cents:, iterations: 320_000)
    state = ((order_id.to_i * 1_103_515_245) ^ total_cents.to_i) & 0xffffffff_ffffffff
    acc = "#{order_id}:#{total_cents}".b
    i = 0
    while i < iterations
      state = ((state * 6_364_136_223_846_793_005) + 1_442_695_040_888_963_407 + i) & 0xffffffff_ffffffff
      acc = Digest::SHA256.digest("#{acc}:#{state}") if (i & 255).zero?
      i += 1
    end
    Digest::SHA256.hexdigest("#{acc}:#{state}")[0, 16]
  end
end
