package com.evoura.ververica.saga.serde.deserialization;

import com.evoura.ververica.saga.serde.OrderEvent;
import com.evoura.ververica.saga.serde.OrderEventType;
import java.math.BigDecimal;

public class BalanceCheck extends OrderEvent {
  public String userId;
  public BigDecimal transactionValue;
  public boolean hasBalance;

  public BalanceCheck() {
    super(OrderEventType.BALANCE_CHECK);
  }

  public BalanceCheck(
      String orderId,
      Long timestamp,
      String userId,
      BigDecimal transactionValue,
      boolean hasBalance) {
    super(orderId, OrderEventType.BALANCE_CHECK, timestamp);
    this.userId = userId;
    this.transactionValue = transactionValue;
    this.hasBalance = hasBalance;
  }
}
