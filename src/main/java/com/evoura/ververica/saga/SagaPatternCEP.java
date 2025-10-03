package com.evoura.ververica.saga;

import com.evoura.ververica.saga.function.PeriodicWatermarkGenerator;
import com.evoura.ververica.saga.function.SagaPatternProcessFunction;
import com.evoura.ververica.saga.function.TimeoutOrderProcessFunction;
import com.evoura.ververica.saga.pattern.CepPattern;
import com.evoura.ververica.saga.serde.OrderEvent;
import java.time.Duration;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.cep.CEP;
import org.apache.flink.cep.PatternStream;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class SagaPatternCEP {

  private final StreamExecutionEnvironment env;

  public SagaPatternCEP(StreamExecutionEnvironment env) {
    Configuration config = new Configuration();
    config.set(PipelineOptions.GENERIC_TYPES, false);
    config.set(PipelineOptions.AUTO_GENERATE_UIDS, false);
    config.set(PipelineOptions.AUTO_WATERMARK_INTERVAL, Duration.ofMillis(500));
    env.configure(config);

    this.env = env;
  }

  public void configure(DataStream<OrderEvent> stream, Sink<OrderEvent> sink) {
    // Configure watermark
    final var keyedOrderEventStream =
        configureWatermark(stream).keyBy((orderEvent -> orderEvent.orderId));

    // Initialize CEP pattern stream
    PatternStream<OrderEvent> patternStream =
        CEP.pattern(keyedOrderEventStream, CepPattern.createPattern());

    // Process saga pattern
    SingleOutputStreamOperator<OrderEvent> processedStream =
        patternStream
            .process(new SagaPatternProcessFunction())
            .uid(SagaPatternProcessFunction.UID)
            .name(SagaPatternProcessFunction.UID);

    // Sink completed orders
    processedStream.sinkTo(sink).uid("order-completed-sink").name("order-completed-sink");

    // Process and sink timeout orders
    processedStream
        .getSideOutput(SagaPatternProcessFunction.OUTPUT_TAG)
        .process(new TimeoutOrderProcessFunction())
        .uid(TimeoutOrderProcessFunction.UID)
        .name(TimeoutOrderProcessFunction.UID)
        .sinkTo(sink)
        .uid("order-timeout-sink");
  }

  public StreamExecutionEnvironment env() {
    return env;
  }

  private static SingleOutputStreamOperator<OrderEvent> configureWatermark(
      final DataStream<OrderEvent> stream) {
    WatermarkStrategy<OrderEvent> watermarkStrategy =
        WatermarkStrategy.forGenerator((ctx) -> new PeriodicWatermarkGenerator())
            .withTimestampAssigner((event, timestamp) -> event.timestamp);

    return stream.assignTimestampsAndWatermarks(watermarkStrategy).uid("watermark-assignment");
  }
}
