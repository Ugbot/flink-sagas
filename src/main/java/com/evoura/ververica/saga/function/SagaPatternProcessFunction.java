package com.evoura.ververica.saga.function;

import com.evoura.ververica.saga.pattern.PatternName;
import com.evoura.ververica.saga.serde.OrderEvent;
import com.evoura.ververica.saga.serde.deserialization.OrderCreated;
import com.evoura.ververica.saga.serde.deserialization.TradeExecuted;
import com.evoura.ververica.saga.serde.serialization.OrderCompleted;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.cep.functions.PatternProcessFunction;
import org.apache.flink.cep.functions.TimedOutPartialMatchHandler;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class SagaPatternProcessFunction extends PatternProcessFunction<OrderEvent, OrderEvent>
    implements TimedOutPartialMatchHandler<OrderEvent> {

  private static final Logger LOG = LoggerFactory.getLogger(SagaPatternProcessFunction.class);
  public static final String UID = SagaPatternProcessFunction.class.getSimpleName();
  public static final OutputTag<Map<String, List<OrderEvent>>> OUTPUT_TAG =
      new OutputTag<>(
          "timeout",
          Types.MAP(Types.STRING, Types.LIST(new TypeHint<OrderEvent>() {}.getTypeInfo())));

  @Override
  public void processMatch(
      Map<String, List<OrderEvent>> pattern, Context ctx, Collector<OrderEvent> out) {
    OrderCreated orderCreated = (OrderCreated) pattern.get(PatternName.ORDER_CREATED.name()).get(0);

    List<OrderEvent> tradeExecutedEvents = pattern.get(PatternName.TRADE_EXECUTED.name());
    int totalExecutedQuantity =
        tradeExecutedEvents.stream()
            .map(orderEvent -> (TradeExecuted) orderEvent)
            .mapToInt(tradeExecuted -> tradeExecuted.executedQuantity)
            .sum();

    if (totalExecutedQuantity < orderCreated.requestedQuantity) {
      LOG.info(
          "Order {} not yet completed (totalExecutedQuantity: {})",
          orderCreated.orderId,
          totalExecutedQuantity);
      return;
    }

    out.collect(
        new OrderCompleted(
            orderCreated.orderId,
            Instant.now().getEpochSecond(),
            totalExecutedQuantity,
            OrderCompleted.Status.SUCCESSFUL));
  }

  @Override
  public void processTimedOutMatch(Map<String, List<OrderEvent>> pattern, Context ctx) {
    LOG.info(
        "Triggering side output for timeout on order {}",
        pattern.get(PatternName.ORDER_CREATED.name()).get(0).orderId);

    ctx.output(OUTPUT_TAG, pattern);
  }
}
