package com.evoura.ververica.saga.serde.deserialization;

import com.evoura.ververica.saga.serde.OrderEvent;
import com.evoura.ververica.saga.serde.OrderEventType;

public class PriceMatchInitiated extends OrderEvent {
  public String[] users;

  public PriceMatchInitiated() {
    super(OrderEventType.PRICE_MATCH_INITIATED);
  }

  public PriceMatchInitiated(String orderId, Long timestamp, String[] users) {
    super(orderId, OrderEventType.PRICE_MATCH_INITIATED, timestamp);
    this.users = users;
  }
}
