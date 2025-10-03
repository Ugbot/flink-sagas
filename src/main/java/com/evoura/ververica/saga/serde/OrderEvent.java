package com.evoura.ververica.saga.serde;

import java.io.Serializable;

public abstract class OrderEvent implements Serializable {
  public String orderId;
  public OrderEventType event;
  public Long timestamp;

  public OrderEvent() {}

  public OrderEvent(OrderEventType event) {
    this.event = event;
  }

  public OrderEvent(String orderId, OrderEventType event, Long timestamp) {
    this.orderId = orderId;
    this.event = event;
    this.timestamp = timestamp;
  }
}
