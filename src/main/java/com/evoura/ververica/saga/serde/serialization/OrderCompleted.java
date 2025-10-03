package com.evoura.ververica.saga.serde.serialization;

import com.evoura.ververica.saga.serde.OrderEvent;
import com.evoura.ververica.saga.serde.OrderEventType;

public class OrderCompleted extends OrderEvent {
  public int totalExecutedQuantity;
  public Status status;

  public OrderCompleted() {
    super(OrderEventType.ORDER_COMPLETED);
  }

  public OrderCompleted(String orderId, Long timestamp, int totalExecutedQuantity, Status status) {
    super(orderId, OrderEventType.ORDER_COMPLETED, timestamp);
    this.totalExecutedQuantity = totalExecutedQuantity;
    this.status = status;
  }

  public enum Status {
    SUCCESSFUL,
    FAILED,
  }
}
