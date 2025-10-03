package com.evoura.ververica.saga;

import static org.junit.jupiter.api.Assertions.assertTrue;

import com.evoura.KafkaAdmin;
import org.apache.flink.api.common.JobStatus;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.DeserializationFeature;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.utility.DockerImageName;

public abstract class IntegrationTestBase {

  protected static final ObjectMapper MAPPER =
      new ObjectMapper()
          .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false)
          .configure(DeserializationFeature.READ_ENUMS_USING_TO_STRING, true);

  protected SagaPatternCEP sagaPatternCEP;
  protected KafkaAdmin kafkaAdmin;

  @Container
  protected static final KafkaContainer KAFKA =
      new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.5.1"))
          .withNetwork(Network.newNetwork());

  @BeforeAll
  static void kafkaIsRunning() {
    assertTrue(KAFKA.isRunning());
  }

  @BeforeEach
  void initSagaPattern() throws Exception {
    sagaPatternCEP = DataStreamJob.createSagaPatternStream(KAFKA.getBootstrapServers());
    sagaPatternCEP.env().setParallelism(1);

    kafkaAdmin = new KafkaAdmin(KAFKA.getBootstrapServers());
  }

  protected void startJob() throws Exception {
    final var jobClient = sagaPatternCEP.env().executeAsync();

    while (true) {
      final var jobStatus = jobClient.getJobStatus().get();

      if (jobStatus.equals(JobStatus.RUNNING)) {
        break;
      } else if (jobStatus.equals(JobStatus.FAILED)) {
        throw new RuntimeException("SagaPatternCEP Flink job failed to start!");
      }

      Thread.sleep(500);
    }
  }
}
