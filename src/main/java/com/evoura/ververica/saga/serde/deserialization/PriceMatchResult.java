package com.evoura.ververica.saga.serde.deserialization;

import com.evoura.ververica.saga.serde.OrderEvent;
import com.evoura.ververica.saga.serde.OrderEventType;
import java.math.BigDecimal;

public class PriceMatchResult extends OrderEvent {
  public String userId;
  public BigDecimal priceOffered;
  public int matchedQuantity;

  public PriceMatchResult() {
    super(OrderEventType.PRICE_MATCH_RESULT);
  }

  public PriceMatchResult(
      String orderId, Long timestamp, String userId, BigDecimal priceOffered, int matchedQuantity) {
    super(orderId, OrderEventType.PRICE_MATCH_RESULT, timestamp);
    this.userId = userId;
    this.priceOffered = priceOffered;
    this.matchedQuantity = matchedQuantity;
  }
}
