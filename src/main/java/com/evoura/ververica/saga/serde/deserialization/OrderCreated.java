package com.evoura.ververica.saga.serde.deserialization;

import com.evoura.ververica.saga.serde.OrderEvent;
import com.evoura.ververica.saga.serde.OrderEventType;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.math.BigDecimal;

public class OrderCreated extends OrderEvent {
  public String userId;
  public int requestedQuantity;
  public BigDecimal priceLimit;
  public Direction side;

  public OrderCreated() {
    super(OrderEventType.ORDER_CREATED);
  }

  public OrderCreated(
      String orderId,
      Long timestamp,
      String userId,
      int requestedQuantity,
      BigDecimal priceLimit,
      Direction side) {
    super(orderId, OrderEventType.ORDER_CREATED, timestamp);
    this.userId = userId;
    this.requestedQuantity = requestedQuantity;
    this.priceLimit = priceLimit;
    this.side = side;
  }

  public enum Direction {
    @JsonProperty("buy")
    BUY,
    @JsonProperty("sell")
    SELL,
  }
}
