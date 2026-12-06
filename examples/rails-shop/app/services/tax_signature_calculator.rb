# frozen_string_literal: true

require "digest"

class TaxSignatureCalculator
  # Runs deterministic CPU work (~60ms) so StackProf (101Hz) reliably records
  # multiple samples inside TaxSignatureCalculator#compute_digest when profiling.
  def compute_digest(order_id:, total_cents:, iterations: 105_000)
    acc = "#{order_id}:#{total_cents}".b
    iterations.times do |i|
      acc = Digest::SHA256.digest("#{acc}:#{i}")
    end
    acc.unpack1("H*")[0, 16]
  end
end
