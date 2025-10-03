package com.evoura.ververica.saga.serde;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;

public enum OrderEventType {
  ORDER_CREATED("order-created"),
  PRICE_MATCH_INITIATED("price-match-initiated"),
  PRICE_MATCH_RESULT("price-match-result"),
  AVAILABILITY_CHECK("availability-check"),
  BALANCE_CHECK("balance-check"),
  TRADE_EXECUTED("trade-executed"),
  ORDER_COMPLETED("order-completed"),
  TRANSACTION_ROLLBACK("transaction-rollback");

  private final String value;

  OrderEventType(final String value) {
    this.value = value;
  }

  @JsonValue
  public String getValue() {
    return value;
  }

  @JsonCreator
  public static OrderEventType from(String value) {
    for (OrderEventType type : values()) {
      if (type.value.equals(value)) {
        return type;
      }
    }
    throw new IllegalArgumentException("Unknown order event type: " + value);
  }
}
