package com.evoura.ververica.saga;

import static com.evoura.assertions.AssertionsWithTimeout.assertUntilTimeout;
import static org.junit.jupiter.api.Assertions.assertEquals;

import com.evoura.infra.sink.TestSink;
import com.evoura.ververica.saga.serde.OrderEvent;
import com.evoura.ververica.saga.serde.deserialization.AvailabilityCheck;
import com.evoura.ververica.saga.serde.deserialization.BalanceCheck;
import com.evoura.ververica.saga.serde.deserialization.OrderCreated;
import com.evoura.ververica.saga.serde.deserialization.PriceMatchInitiated;
import com.evoura.ververica.saga.serde.deserialization.PriceMatchResult;
import com.evoura.ververica.saga.serde.deserialization.TradeExecuted;
import com.evoura.ververica.saga.serde.serialization.OrderCompleted;
import com.evoura.ververica.saga.serde.serialization.TransactionRollback;
import java.math.BigDecimal;
import java.util.List;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

public class SagaPatternCEPTest {

  public static final int TIMEOUT_MILLIS = 2_000;

  private SagaPatternCEP sagaPatternCEP;

  @BeforeEach
  void initSagaPattern() {
    sagaPatternCEP = new SagaPatternCEP(StreamExecutionEnvironment.getExecutionEnvironment());
    sagaPatternCEP.env().setParallelism(1);
  }

  @AfterEach
  void clearSink() {
    TestSink.clear();
  }

  @Test
  void test_sagaCompletesTransactionWithCompletedFulfillment() throws Exception {
    OrderCreated orderCreated =
        new OrderCreated(
            "order-000", 0L, "user-id", 10, new BigDecimal(100L), OrderCreated.Direction.BUY);
    PriceMatchInitiated priceMatchInitiated =
        new PriceMatchInitiated("order-000", 100L, List.of("user-2").toArray(new String[0]));
    PriceMatchResult priceMatchResult =
        new PriceMatchResult("order-000", 200L, "user-2", new BigDecimal(99L), 10);
    AvailabilityCheck availabilityCheck =
        new AvailabilityCheck("order-000", 300L, "user-2", 10, true);
    BalanceCheck balanceCheck =
        new BalanceCheck("order-000", 400L, "user-id", new BigDecimal(990L), true);
    TradeExecuted tradeExecuted = new TradeExecuted("order-000", 500L, "user-2", "user-1", 10);

    List<OrderEvent> orderEvents =
        List.of(
            orderCreated,
            priceMatchInitiated,
            priceMatchResult,
            availabilityCheck,
            balanceCheck,
            tradeExecuted);

    runSagaPipelineFromList(orderEvents);

    assertUntilTimeout(() -> assertEquals(1, TestSink.sinkedValues.size()), TIMEOUT_MILLIS);

    OrderCompleted orderCompleted = (OrderCompleted) TestSink.sinkedValues.get(0);

    assertEquals("order-000", orderCompleted.orderId);
    assertEquals(OrderCompleted.Status.SUCCESSFUL, orderCompleted.status);
    assertEquals(10, orderCompleted.totalExecutedQuantity);
  }

  @Test
  void test_sagaCompletesAfterFailureWithoutRollback() throws Exception {
    long timestamp = System.currentTimeMillis();
    OrderCreated orderCreated =
        new OrderCreated(
            "order-000",
            timestamp,
            "user-id",
            10,
            new BigDecimal(100L),
            OrderCreated.Direction.BUY);
    PriceMatchInitiated priceMatchInitiated =
        new PriceMatchInitiated("order-000", timestamp, List.of("user-2").toArray(new String[0]));
    PriceMatchResult priceMatchResult =
        new PriceMatchResult("order-000", timestamp, "user-2", new BigDecimal(99L), 10);
    AvailabilityCheck availabilityCheck =
        new AvailabilityCheck("order-000", timestamp, "user-2", 10, true);

    List<OrderEvent> orderEvents =
        List.of(orderCreated, priceMatchInitiated, priceMatchResult, availabilityCheck);

    runSagaPipelineFromList(orderEvents);

    assertUntilTimeout(() -> assertEquals(1, TestSink.sinkedValues.size()), TIMEOUT_MILLIS);

    OrderCompleted orderCompleted = (OrderCompleted) TestSink.sinkedValues.get(0);

    assertEquals("order-000", orderCompleted.orderId);
    assertEquals(OrderCompleted.Status.FAILED, orderCompleted.status);
    assertEquals(0, orderCompleted.totalExecutedQuantity);
  }

  @Test
  void test_sagaCompletesAfterFailureWithRollback() throws Exception {
    long timestamp = System.currentTimeMillis();
    OrderCreated orderCreated =
        new OrderCreated(
            "order-000",
            timestamp,
            "user-id",
            10,
            new BigDecimal(100L),
            OrderCreated.Direction.BUY);
    PriceMatchInitiated priceMatchInitiated =
        new PriceMatchInitiated(
            "order-000", timestamp + 1, List.of("user-2").toArray(new String[0]));
    PriceMatchResult priceMatchResult =
        new PriceMatchResult("order-000", timestamp + 2, "user-2", new BigDecimal(99L), 10);
    AvailabilityCheck availabilityCheck =
        new AvailabilityCheck("order-000", timestamp + 3, "user-2", 5, true);
    BalanceCheck balanceCheck =
        new BalanceCheck("order-000", timestamp + 4, "user-id", new BigDecimal(990L), true);
    TradeExecuted tradeExecuted =
        new TradeExecuted("order-000", timestamp + 5, "user-2", "user-1", 5);

    List<OrderEvent> orderEvents =
        List.of(
            orderCreated,
            priceMatchInitiated,
            priceMatchResult,
            availabilityCheck,
            balanceCheck,
            tradeExecuted);

    runSagaPipelineFromList(orderEvents);

    assertUntilTimeout(() -> assertEquals(2, TestSink.sinkedValues.size()), TIMEOUT_MILLIS);

    TransactionRollback transactionRollback = (TransactionRollback) TestSink.sinkedValues.get(0);
    assertEquals(tradeExecuted.executedQuantity, transactionRollback.rollbackQuantity);
    assertEquals(tradeExecuted.from, transactionRollback.to);
    assertEquals(tradeExecuted.to, transactionRollback.from);

    OrderCompleted orderCompleted = (OrderCompleted) TestSink.sinkedValues.get(1);
    assertEquals(orderCreated.orderId, orderCompleted.orderId);
    assertEquals(0, orderCompleted.totalExecutedQuantity);
    assertEquals(OrderCompleted.Status.FAILED, orderCompleted.status);
  }

  @Test
  void test_sagaCompletesWithMultipleTrades() throws Exception {
    long timestamp = System.currentTimeMillis();
    OrderCreated orderCreated =
        new OrderCreated(
            "order-000",
            timestamp,
            "user-id",
            10,
            new BigDecimal(100L),
            OrderCreated.Direction.BUY);
    PriceMatchInitiated priceMatchInitiated =
        new PriceMatchInitiated(
            "order-000", timestamp + 1, List.of("user-2", "user-3").toArray(new String[0]));
    PriceMatchResult priceMatchResult1 =
        new PriceMatchResult("order-000", timestamp + 2, "user-2", new BigDecimal(99L), 5);
    PriceMatchResult priceMatchResult2 =
        new PriceMatchResult("order-000", timestamp + 3, "user-3", new BigDecimal(98L), 5);
    AvailabilityCheck availabilityCheck1 =
        new AvailabilityCheck("order-000", timestamp + 4, "user-2", 5, true);
    AvailabilityCheck availabilityCheck2 =
        new AvailabilityCheck("order-000", timestamp + 5, "user-3", 5, true);
    BalanceCheck balanceCheck1 =
        new BalanceCheck("order-000", timestamp + 6, "user-id", new BigDecimal(495L), true);
    TradeExecuted tradeExecuted1 =
        new TradeExecuted("order-000", timestamp + 7, "user-2", "user-1", 5);
    BalanceCheck balanceCheck2 =
        new BalanceCheck("order-000", timestamp + 8, "user-id", new BigDecimal(490L), true);
    TradeExecuted tradeExecuted2 =
        new TradeExecuted("order-000", timestamp + 9, "user-3", "user-1", 5);

    List<OrderEvent> orderEvents =
        List.of(
            orderCreated,
            priceMatchInitiated,
            priceMatchResult1,
            priceMatchResult2,
            availabilityCheck1,
            availabilityCheck2,
            balanceCheck1,
            tradeExecuted1,
            balanceCheck2,
            tradeExecuted2);

    runSagaPipelineFromList(orderEvents);

    assertUntilTimeout(() -> assertEquals(1, TestSink.sinkedValues.size()), TIMEOUT_MILLIS);

    OrderCompleted orderCompleted = (OrderCompleted) TestSink.sinkedValues.get(0);

    assertEquals("order-000", orderCompleted.orderId);
    assertEquals(OrderCompleted.Status.SUCCESSFUL, orderCompleted.status);
    assertEquals(10, orderCompleted.totalExecutedQuantity);
  }

  @Test
  void test_sagaCompletesAfterFailureWithMultipleTradesAndRollback() throws Exception {
    long timestamp = System.currentTimeMillis();
    OrderCreated orderCreated =
        new OrderCreated(
            "order-000",
            timestamp + 1,
            "user-id",
            10,
            new BigDecimal(100L),
            OrderCreated.Direction.BUY);
    PriceMatchInitiated priceMatchInitiated =
        new PriceMatchInitiated(
            "order-000", timestamp + 2, List.of("user-2", "user-3").toArray(new String[0]));
    PriceMatchResult priceMatchResult1 =
        new PriceMatchResult("order-000", timestamp + 3, "user-2", new BigDecimal(99L), 5);
    PriceMatchResult priceMatchResult2 =
        new PriceMatchResult("order-000", timestamp + 4, "user-3", new BigDecimal(98L), 5);
    AvailabilityCheck availabilityCheck1 =
        new AvailabilityCheck("order-000", timestamp + 5, "user-2", 5, true);
    AvailabilityCheck availabilityCheck2 =
        new AvailabilityCheck("order-000", timestamp + 6, "user-3", 5, true);
    BalanceCheck balanceCheck =
        new BalanceCheck("order-000", timestamp + 7, "user-id", new BigDecimal(495L), true);
    TradeExecuted tradeExecuted =
        new TradeExecuted("order-000", timestamp + 8, "user-2", "user-1", 5);

    List<OrderEvent> orderEvents =
        List.of(
            orderCreated,
            priceMatchInitiated,
            priceMatchResult1,
            priceMatchResult2,
            availabilityCheck1,
            availabilityCheck2,
            balanceCheck,
            tradeExecuted);

    runSagaPipelineFromList(orderEvents);

    assertUntilTimeout(() -> assertEquals(2, TestSink.sinkedValues.size()), TIMEOUT_MILLIS);

    TransactionRollback transactionRollback = (TransactionRollback) TestSink.sinkedValues.get(0);
    assertEquals(tradeExecuted.executedQuantity, transactionRollback.rollbackQuantity);
    assertEquals(tradeExecuted.from, transactionRollback.to);
    assertEquals(tradeExecuted.to, transactionRollback.from);

    OrderCompleted orderCompleted = (OrderCompleted) TestSink.sinkedValues.get(1);
    assertEquals(orderCreated.orderId, orderCompleted.orderId);
    assertEquals(0, orderCompleted.totalExecutedQuantity);
    assertEquals(OrderCompleted.Status.FAILED, orderCompleted.status);
  }

  private void runSagaPipelineFromList(List<OrderEvent> orderEvents) throws Exception {
    SingleOutputStreamOperator<OrderEvent> stream =
        sagaPatternCEP
            .env()
            .fromElements(OrderEvent.class, orderEvents.toArray(new OrderEvent[0]))
            .uid("test-stream");

    sagaPatternCEP.configure(stream, new TestSink<>());
    sagaPatternCEP.env().executeAsync();
  }
}
