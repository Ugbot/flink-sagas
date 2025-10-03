package com.evoura;

import com.evoura.ververica.saga.serde.OrderEvent;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.testcontainers.shaded.com.fasterxml.jackson.core.JsonProcessingException;
import org.testcontainers.shaded.com.fasterxml.jackson.databind.ObjectMapper;
import org.testcontainers.shaded.com.fasterxml.jackson.databind.SerializationFeature;
import org.testcontainers.shaded.org.awaitility.Awaitility;

public class KafkaAdmin {
  private final ObjectMapper mapper;
  private final String bootstrapServers;

  public KafkaAdmin(String bootstrapServers) {
    this.mapper = new ObjectMapper().configure(SerializationFeature.WRITE_ENUMS_USING_INDEX, true);
    this.bootstrapServers = bootstrapServers;
  }

  public void createKafkaTopic(String topicName) throws Exception {
    Properties properties = new Properties();
    properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

    try (AdminClient adminClient = AdminClient.create(properties)) {
      try {
        adminClient.deleteTopics(List.of(topicName)).all().get(10, TimeUnit.SECONDS);
      } catch (ExecutionException e) {
        // The topic might not exist, continuing with topic creation
      }

      // Wait for the topic to be deleted
      int retryCount = 0;
      int maxRetries = 5;
      while (retryCount < maxRetries) {
        DescribeTopicsResult describeTopicsResult = adminClient.describeTopics(List.of(topicName));
        KafkaFuture<TopicDescription> topicDescriptionFuture =
            describeTopicsResult.values().get(topicName);
        try {
          TopicDescription topicDescription = topicDescriptionFuture.get(10, TimeUnit.SECONDS);
          if (topicDescription == null) {
            break;
          }
        } catch (Exception e) {
          break;
        }
        retryCount++;
        Thread.sleep(1000);

        if (retryCount == maxRetries) {
          throw new RuntimeException(
              "Failed to create topic " + topicName + ", unable to delete old topic.");
        }
      }

      Thread.sleep(1000);
      NewTopic newTopic = new NewTopic(topicName, 1, (short) 1);
      adminClient.createTopics(List.of(newTopic)).all().get(10, TimeUnit.SECONDS);
    } catch (Exception e) {
      System.out.println("Failed to create topic " + topicName + ". " + e.getMessage());
    }
  }

  public void removeKafkaTopic(List<String> topics) throws Exception {
    Properties properties = new Properties();
    properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);

    try (AdminClient adminClient = AdminClient.create(properties)) {
      adminClient.deleteTopics(topics).all().get(10, TimeUnit.SECONDS);
    }
  }

  public void publishKafkaRecords(List<? extends OrderEvent> records, String topic) {
    try (var kafkaProducer = createKafkaProducer()) {
      records.forEach(
          record -> {
            try {
              String recordValue = mapper.writeValueAsString(record);
              kafkaProducer.send(
                  new ProducerRecord<>(topic, null, record.timestamp, null, recordValue));
            } catch (JsonProcessingException e) {
              throw new RuntimeException(e);
            }
          });
    }
  }

  public List<ConsumerRecord<String, String>> getKafkaRecords(String topic, int expectedRecords) {
    List<ConsumerRecord<String, String>> result = new ArrayList<>();

    try (KafkaConsumer<String, String> consumer = createKafkaConsumer()) {
      consumer.subscribe(List.of(topic));

      Awaitility.await()
          .pollDelay(Duration.ofSeconds(1))
          .pollInterval(Duration.ofSeconds(1))
          .timeout(Duration.ofSeconds(15))
          .until(
              () -> {
                ConsumerRecords<String, String> consumerRecords =
                    consumer.poll(Duration.ofSeconds(1));
                consumerRecords.iterator().forEachRemaining(result::add);
                return result.size() == expectedRecords;
              });
    }

    return result;
  }

  private KafkaProducer<String, String> createKafkaProducer() {
    Properties properties = new Properties();
    properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    properties.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    properties.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
    return new KafkaProducer<>(properties);
  }

  private KafkaConsumer<String, String> createKafkaConsumer() {
    Properties properties = new Properties();
    properties.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
    properties.put(ConsumerConfig.GROUP_ID_CONFIG, "ververica-ai-agent-" + UUID.randomUUID());
    properties.put(
        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    properties.put(
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
    properties.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
    return new KafkaConsumer<>(properties);
  }
}
