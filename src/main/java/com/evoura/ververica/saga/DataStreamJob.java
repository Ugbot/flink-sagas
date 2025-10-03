package com.evoura.ververica.saga;

import com.evoura.ververica.saga.serde.EventDeserializerSchema;
import com.evoura.ververica.saga.serde.OrderEvent;
import java.util.Properties;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.java.utils.ParameterTool;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.json.JsonSerializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;

public class DataStreamJob {

  public static void main(String[] args) throws Exception {
    System.setProperty("user.timezone", "UTC");

    ParameterTool parameterTool = ParameterTool.fromArgs(args);

    SagaPatternCEP sagaPatternCEP = createSagaPatternStream(parameterTool.get("kafka.bootstrap-servers", "localhost:9092"));

    sagaPatternCEP.env().execute("Ververica Distributed SAGA pattern - CEP");
  }

  public static SagaPatternCEP createSagaPatternStream(String bootstrapServers) throws Exception {
    final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    SagaPatternCEP sagaPatternCEP = new SagaPatternCEP(env);

    Properties properties = new Properties();

    KafkaSource<OrderEvent> kafkaSource =
        KafkaSource.<OrderEvent>builder()
            .setBootstrapServers(bootstrapServers)
            .setProperties(properties)
            .setTopics("transaction-event")
            .setGroupId("ververica-distributed-saga")
            .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
            .setValueOnlyDeserializer(new EventDeserializerSchema())
            .build();

    DataStream<OrderEvent> stream =
        env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(), "event-kafka-source")
            .uid("event-kafka-source");

    KafkaSink<OrderEvent> kafkaSink =
        KafkaSink.<OrderEvent>builder()
            .setBootstrapServers(bootstrapServers)
            .setRecordSerializer(
                KafkaRecordSerializationSchema.builder()
                    .setTopic("transaction-output")
                    .setValueSerializationSchema(new JsonSerializationSchema<OrderEvent>())
                    .build())
            .build();

    sagaPatternCEP.configure(stream, kafkaSink);
    return sagaPatternCEP;
  }
}
