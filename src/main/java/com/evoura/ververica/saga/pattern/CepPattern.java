package com.evoura.ververica.saga.pattern;

import com.evoura.ververica.saga.serde.OrderEvent;
import com.evoura.ververica.saga.serde.OrderEventType;
import com.evoura.ververica.saga.serde.deserialization.AvailabilityCheck;
import com.evoura.ververica.saga.serde.deserialization.BalanceCheck;
import com.evoura.ververica.saga.serde.deserialization.OrderCreated;
import com.evoura.ververica.saga.serde.deserialization.PriceMatchResult;
import org.apache.flink.cep.pattern.Pattern;
import org.apache.flink.cep.pattern.conditions.IterativeCondition;
import org.apache.flink.streaming.api.windowing.time.Time;

public class CepPattern {
  private CepPattern() {}

  // TODO
  //  (pedro) Fix examples
  public static Pattern<OrderEvent, ?> createPattern() {
    return Pattern.<OrderEvent>begin(PatternName.ORDER_CREATED.name())
        .where(new EventTypeCondition(OrderEventType.ORDER_CREATED))
        //
        .next(PatternName.PRICE_MATCH_INITIATED.name())
        .where(new EventTypeCondition(OrderEventType.PRICE_MATCH_INITIATED))
        //
        .next(PatternName.PRICE_MATCH_RESULT.name())
        .where(new EventTypeCondition(OrderEventType.PRICE_MATCH_RESULT))
        .where(
            new IterativeCondition<>() {
              @Override
              public boolean filter(OrderEvent current, Context<OrderEvent> context)
                  throws Exception {
                OrderCreated orderCreated =
                    (OrderCreated)
                        context
                            .getEventsForPattern(PatternName.ORDER_CREATED.name())
                            .iterator()
                            .next();
                PriceMatchResult priceMatchResult = (PriceMatchResult) current;

                if (OrderCreated.Direction.BUY.equals(orderCreated.side)) {
                  return priceMatchResult.priceOffered.compareTo(orderCreated.priceLimit) < 1;
                }

                return priceMatchResult.priceOffered.compareTo(orderCreated.priceLimit) > -1;
              }
            })
        .oneOrMore()
        .greedy()
        .consecutive()
        .next(PatternName.AVAILABILITY_CHECK.name())
        .where(new EventTypeCondition(OrderEventType.AVAILABILITY_CHECK))
        .where(
            new IterativeCondition<>() {
              @Override
              public boolean filter(OrderEvent current, Context<OrderEvent> context) {
                AvailabilityCheck availabilityCheck = (AvailabilityCheck) current;

                return availabilityCheck.isAvailable;
              }
            })
        .oneOrMore()
        .greedy()
        .consecutive()
        //
        .next(
            Pattern.<OrderEvent>begin(PatternName.BALANCE_CHECK.name())
                .where(new EventTypeCondition(OrderEventType.BALANCE_CHECK))
                .where(
                    new IterativeCondition<>() {
                      @Override
                      public boolean filter(OrderEvent current, Context<OrderEvent> context) {
                        BalanceCheck balanceCheck = (BalanceCheck) current;

                        return balanceCheck.hasBalance;
                      }
                    })
                //
                .next(PatternName.TRADE_EXECUTED.name())
                .where(new EventTypeCondition(OrderEventType.TRADE_EXECUTED))
                .oneOrMore())
        .within(Time.seconds(5));
  }

  static class EventTypeCondition extends IterativeCondition<OrderEvent> {

    private final OrderEventType type;

    public EventTypeCondition(OrderEventType type) {
      this.type = type;
    }

    @Override
    public boolean filter(OrderEvent orderEvent, Context<OrderEvent> context) {
      return type.equals(orderEvent.event);
    }
  }
}
