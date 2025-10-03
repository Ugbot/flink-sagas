package com.evoura.ververica.saga.serde.deserialization;

import com.evoura.ververica.saga.serde.OrderEvent;
import com.evoura.ververica.saga.serde.OrderEventType;

public class TradeExecuted extends OrderEvent {
  public String from;
  public String to;
  public int executedQuantity;

  public TradeExecuted() {
    super(OrderEventType.TRADE_EXECUTED);
  }

  public TradeExecuted(
      String orderId, Long timestamp, String from, String to, int executedQuantity) {
    super(orderId, OrderEventType.TRADE_EXECUTED, timestamp);
    this.from = from;
    this.to = to;
    this.executedQuantity = executedQuantity;
  }
}
