package com.evoura.ververica.saga;

import static org.junit.jupiter.api.Assertions.assertEquals;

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
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.testcontainers.junit.jupiter.Testcontainers;

@Testcontainers
public class SagaPatternCEPITTest extends IntegrationTestBase {

  @Test
  void testIT_itExecutesOrderCompleted() throws Exception {
    kafkaAdmin.createKafkaTopic("transaction-event");
    kafkaAdmin.createKafkaTopic("transaction-output");

    startJob();

    final var timestamp = System.currentTimeMillis();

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
        new AvailabilityCheck("order-000", timestamp + 3, "user-2", 10, true);
    BalanceCheck balanceCheck =
        new BalanceCheck("order-000", timestamp + 4, "user-2", new BigDecimal(990L), true);
    TradeExecuted tradeExecuted =
        new TradeExecuted("order-000", timestamp + 5, "user-2", "user-1", 10);

    List<OrderEvent> orderEvents =
        List.of(
            orderCreated,
            priceMatchInitiated,
            priceMatchResult,
            availabilityCheck,
            balanceCheck,
            tradeExecuted);
    kafkaAdmin.publishKafkaRecords(orderEvents, "transaction-event");

    List<ConsumerRecord<String, String>> kafkaRecords =
        kafkaAdmin.getKafkaRecords("transaction-output", 1);

    assertEquals(1, kafkaRecords.size());

    OrderCompleted orderCompleted =
        MAPPER.readValue(kafkaRecords.get(0).value(), OrderCompleted.class);

    assertEquals("order-000", orderCompleted.orderId);
    assertEquals(OrderCompleted.Status.SUCCESSFUL, orderCompleted.status);
    assertEquals(10, orderCompleted.totalExecutedQuantity);

    kafkaAdmin.removeKafkaTopic(List.of("transaction-event", "transaction-output"));
  }

  @Test
  void testIT_itExecutesTransactionRollback() throws Exception {
    kafkaAdmin.createKafkaTopic("transaction-event");
    kafkaAdmin.createKafkaTopic("transaction-output");

    startJob();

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
        new BalanceCheck("order-000", 400L, "user-2", new BigDecimal(990L), true);
    TradeExecuted tradeExecuted = new TradeExecuted("order-000", 500L, "user-2", "user-1", 5);

    List<OrderEvent> orderEvents =
        List.of(
            orderCreated,
            priceMatchInitiated,
            priceMatchResult,
            availabilityCheck,
            balanceCheck,
            tradeExecuted);
    kafkaAdmin.publishKafkaRecords(orderEvents, "transaction-event");

    List<ConsumerRecord<String, String>> kafkaRecords =
        kafkaAdmin.getKafkaRecords("transaction-output", 2);

    assertEquals(2, kafkaRecords.size());

    TransactionRollback transactionRollback =
        MAPPER.readValue(kafkaRecords.get(0).value(), TransactionRollback.class);
    assertEquals(tradeExecuted.executedQuantity, transactionRollback.rollbackQuantity);
    assertEquals(tradeExecuted.from, transactionRollback.to);
    assertEquals(tradeExecuted.to, transactionRollback.from);

    OrderCompleted orderCompleted =
        MAPPER.readValue(kafkaRecords.get(1).value(), OrderCompleted.class);
    assertEquals(orderCreated.orderId, orderCompleted.orderId);
    assertEquals(0, orderCompleted.totalExecutedQuantity);
    assertEquals(OrderCompleted.Status.FAILED, orderCompleted.status);

    kafkaAdmin.removeKafkaTopic(List.of("transaction-event", "transaction-output"));
  }
}
