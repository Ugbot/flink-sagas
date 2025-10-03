package com.evoura.ververica.saga.function;

import com.evoura.ververica.saga.pattern.PatternName;
import com.evoura.ververica.saga.serde.OrderEvent;
import com.evoura.ververica.saga.serde.deserialization.OrderCreated;
import com.evoura.ververica.saga.serde.deserialization.TradeExecuted;
import com.evoura.ververica.saga.serde.serialization.OrderCompleted;
import com.evoura.ververica.saga.serde.serialization.TransactionRollback;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

public class TimeoutOrderProcessFunction
    extends ProcessFunction<Map<String, List<OrderEvent>>, OrderEvent> {

  public static final String UID = TimeoutOrderProcessFunction.class.getSimpleName();

  @Override
  public void processElement(
      Map<String, List<OrderEvent>> pattern,
      ProcessFunction<Map<String, List<OrderEvent>>, OrderEvent>.Context context,
      Collector<OrderEvent> out) {

    OrderCreated orderCreated = (OrderCreated) pattern.get(PatternName.ORDER_CREATED.name()).get(0);

    List<OrderEvent> tradeExecutedEvents = pattern.get(PatternName.TRADE_EXECUTED.name());
    if (tradeExecutedEvents == null) {
      out.collect(
          new OrderCompleted(
              orderCreated.orderId,
              Instant.now().getEpochSecond(),
              0,
              OrderCompleted.Status.FAILED));
      return;
    }

    int totalExecutedQuantity =
        tradeExecutedEvents.stream()
            .map(orderEvent -> (TradeExecuted) orderEvent)
            .mapToInt(tradeExecuted -> tradeExecuted.executedQuantity)
            .sum();

    if (totalExecutedQuantity >= orderCreated.requestedQuantity) {
      // it was fulfilled
      return;
    }

    tradeExecutedEvents.stream()
        .map(orderEvent -> (TradeExecuted) orderEvent)
        .forEach(
            tradeExecuted ->
                out.collect(
                    new TransactionRollback(
                        orderCreated.orderId,
                        Instant.now().getEpochSecond(),
                        tradeExecuted.to,
                        tradeExecuted.from,
                        tradeExecuted.executedQuantity,
                        "timeout")));

    out.collect(
        new OrderCompleted(
            orderCreated.orderId, Instant.now().getEpochSecond(), 0, OrderCompleted.Status.FAILED));
  }
}
