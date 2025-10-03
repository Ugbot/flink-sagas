package com.evoura.ververica.saga.serde.deserialization;

import com.evoura.ververica.saga.serde.OrderEvent;
import com.evoura.ververica.saga.serde.OrderEventType;

public class AvailabilityCheck extends OrderEvent {
  public String userId;
  public int availableQuantity;
  public boolean isAvailable;

  public AvailabilityCheck() {
    super(OrderEventType.AVAILABILITY_CHECK);
  }

  public AvailabilityCheck(
      String orderId, Long timestamp, String userId, int availableQuantity, boolean isAvailable) {
    super(orderId, OrderEventType.AVAILABILITY_CHECK, timestamp);
    this.userId = userId;
    this.availableQuantity = availableQuantity;
    this.isAvailable = isAvailable;
  }
}
