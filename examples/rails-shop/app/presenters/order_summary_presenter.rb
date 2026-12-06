# frozen_string_literal: true

class OrderSummaryPresenter
  def initialize(pricing_service: CatalogPricingService.new)
    @pricing_service = pricing_service
  end

  def present(order)
    items = order.line_items.map do |li|
      @pricing_service.line_item_payload(li)
    end
    total_cents = items.sum { |item| item[:price_cents] * item[:qty] }
    signature = @pricing_service.sign_order(order_id: order.id, total_cents: total_cents)
    {
      order_id: order.id,
      items: items,
      total_cents: total_cents,
      signature: signature
    }
  end
end
