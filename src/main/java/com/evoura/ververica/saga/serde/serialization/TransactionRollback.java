package com.evoura.ververica.saga.serde.serialization;

import com.evoura.ververica.saga.serde.OrderEvent;
import com.evoura.ververica.saga.serde.OrderEventType;

public class TransactionRollback extends OrderEvent {
  public String from;
  public String to;
  public int rollbackQuantity;
  public String reason;

  public TransactionRollback() {
    super(OrderEventType.TRANSACTION_ROLLBACK);
  }

  public TransactionRollback(
      String orderId, Long timestamp, String from, String to, int rollbackQuantity, String reason) {
    super(orderId, OrderEventType.TRANSACTION_ROLLBACK, timestamp);
    this.from = from;
    this.to = to;
    this.rollbackQuantity = rollbackQuantity;
    this.reason = reason;
  }
}
