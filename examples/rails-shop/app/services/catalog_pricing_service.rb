# frozen_string_literal: true

class CatalogPricingService
  def initialize(tax_calculator: TaxSignatureCalculator.new)
    @tax_calculator = tax_calculator
  end

  # Deliberate N+1 query inside the service layer so SQL backtrace attribution
  # shows OrderSummaryPresenter#present -> CatalogPricingService#line_item_payload.
  def line_item_payload(line_item)
    product = Product.find(line_item.product_id)
    {
      name: product.name,
      qty: line_item.qty,
      price_cents: product.price_cents
    }
  end

  def sign_order(order_id:, total_cents:)
    @tax_calculator.compute_digest(order_id: order_id, total_cents: total_cents)
  end
end
