package com.shiprocket.flink.util;

import com.shiprocket.flink.stream.DataStream;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import java.io.IOException;
import java.io.InputStream;
import org.apache.avro.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class SchemaUtil {

  private static final Logger LOGGER = LoggerFactory.getLogger(SchemaUtil.class.getName());

  public static Schema getSchema(String schemaRegistryUrl, String inputTopic) {
    CachedSchemaRegistryClient schemaRegistryClient = new CachedSchemaRegistryClient(schemaRegistryUrl, 10);
    Schema inputSchema;
    long schemaFetchStart = System.currentTimeMillis();
    try {
      String subject = inputTopic + "-value";
      inputSchema = new Schema.Parser().parse(schemaRegistryClient.getLatestSchemaMetadata(subject).getSchema());
      LOGGER.info("Kafka Schema fetched in " + (System.currentTimeMillis() - schemaFetchStart) + " ms.");
    } catch (Exception e) {
      LOGGER.error("Failed to fetch schema from Schema Registry", e);
      throw new RuntimeException("Schema fetch failed", e);
    }
    return inputSchema;
  }

  public static Schema getFallbackSchema() {
    try (InputStream input = DataStream.class.getClassLoader().getResourceAsStream("fallbackSchema.avsc")) {
      return new Schema.Parser().parse(input);
    } catch (IOException e) {
      throw new RuntimeException("Failed to load fallback schema", e);
    }
  }
}
