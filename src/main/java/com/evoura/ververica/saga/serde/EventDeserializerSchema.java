package com.evoura.ververica.saga.serde;

import com.evoura.ververica.saga.serde.deserialization.AvailabilityCheck;
import com.evoura.ververica.saga.serde.deserialization.BalanceCheck;
import com.evoura.ververica.saga.serde.deserialization.OrderCreated;
import com.evoura.ververica.saga.serde.deserialization.PriceMatchInitiated;
import com.evoura.ververica.saga.serde.deserialization.PriceMatchResult;
import com.evoura.ververica.saga.serde.deserialization.TradeExecuted;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.java.typeutils.TypeExtractor;

public class EventDeserializerSchema implements DeserializationSchema<OrderEvent> {
  private static final ObjectMapper MAPPER =
      new ObjectMapper()
          .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
          .configure(DeserializationFeature.READ_ENUMS_USING_TO_STRING, true);

  @Override
  public OrderEvent deserialize(byte[] message) throws IOException {
    JsonNode jsonNode = MAPPER.readTree(message);

    String event = jsonNode.get("event").asText();
    switch (event) {
      case "order-created":
        return MAPPER.readValue(message, OrderCreated.class);
      case "price-match-initiated":
        return MAPPER.readValue(message, PriceMatchInitiated.class);
      case "price-match-result":
        return MAPPER.readValue(message, PriceMatchResult.class);
      case "availability-check":
        return MAPPER.readValue(message, AvailabilityCheck.class);
      case "balance-check":
        return MAPPER.readValue(message, BalanceCheck.class);
      case "trade-executed":
        return MAPPER.readValue(message, TradeExecuted.class);
    }

    throw new RuntimeException(String.format("Event `%s` not recognized", event));
  }

  @Override
  public boolean isEndOfStream(OrderEvent nextElement) {
    return false;
  }

  @Override
  public TypeInformation<OrderEvent> getProducedType() {
    return TypeExtractor.getForClass(OrderEvent.class);
  }
}
