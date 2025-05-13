package com.shiprocket.flink.util;

import com.shiprocket.flink.config.Config;
import io.confluent.kafka.schemaregistry.avro.AvroSchema;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.SchemaRegistryClient;
import io.confluent.kafka.schemaregistry.client.rest.exceptions.RestClientException;
import java.io.IOException;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import org.apache.avro.Schema;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListTopicsResult;
import org.apache.kafka.clients.admin.NewTopic;

import static org.apache.calcite.sql.advise.SqlAdvisor.LOGGER;


public class TopicCreationUtil {
  private static void createTopicIfNotExists(String bootstrapServers, String topicName, int partitions, short replicationFactor) {
    Properties props = new Properties();
    props.put("bootstrap.servers", bootstrapServers);

    try (AdminClient adminClient = AdminClient.create(props)) {
      ListTopicsResult topics = adminClient.listTopics();
      boolean topicExists = topics.names().get().contains(topicName);

      if (!topicExists) {
        LOGGER.info("Topic {} does not exist. Creating it now...", topicName);
        NewTopic newTopic = new NewTopic(topicName, partitions, replicationFactor);
        adminClient.createTopics(Collections.singleton(newTopic)).all().get();

        // Register schema for new topic
        Schema fallbackSchema = SchemaUtil.getFallbackSchema();
        registerSchema(Config.getSchemaRegistryUrl(), topicName + "-value", fallbackSchema);

        LOGGER.info("Topic {} created successfully with schema", topicName);
      } else {
        LOGGER.info("Topic {} already exists", topicName);
      }
    } catch (ExecutionException | InterruptedException e) {
      LOGGER.error("Error creating topic {}: {}", topicName, e.getMessage());
      throw new RuntimeException("Failed to create topic " + topicName, e);
    }
  }



  public static void registerSchema(String schemaRegistryUrl, String subject, Schema schema) {
    try {
      SchemaRegistryClient schemaRegistryClient = new CachedSchemaRegistryClient(schemaRegistryUrl, 10);
      AvroSchema parsedSchema = new AvroSchema(schema);
      schemaRegistryClient.register(subject, parsedSchema);
      LOGGER.info("Schema registered successfully for subject: {}", subject);
    } catch (IOException | RestClientException e) {
      LOGGER.error("Error registering schema for subject {}: {}", subject, e.getMessage());
      throw new RuntimeException("Failed to register schema for " + subject, e);
    }
  }

}
