package com.shiprocket.flink.util;

import com.shiprocket.flink.config.AppConfig;
import com.shiprocket.flink.stream.DataStream;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import java.io.IOException;
import java.io.InputStream;
import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;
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
    try (InputStream input = DataStream.class.getClassLoader().getResourceAsStream("shipmentsFallbackSchema.avsc")) {
      if (input != null) {
        return new Schema.Parser().parse(input);
      } else {
        LOGGER.warn("Shipments fallback schema file not found, shipments pipeline may not be configured");
        return createDefaultShipmentsFallbackSchema();
      }
    } catch (IOException e) {
      LOGGER.warn("Failed to load shipments fallback schema file, using default: {}", e.getMessage());
      return createDefaultShipmentsFallbackSchema();
    }
  }

  public static Schema getNDRFallbackSchema() {
    try (InputStream input = DataStream.class.getClassLoader().getResourceAsStream("ndrFallbackSchema.avsc")) {
      if (input != null) {
        return new Schema.Parser().parse(input);
      } else {
        // Return default NDR fallback schema if file not found
        return createDefaultNDRFallbackSchema();
      }
    } catch (IOException e) {
      LOGGER.warn("Failed to load NDR fallback schema file, using default: {}", e.getMessage());
      return createDefaultNDRFallbackSchema();
    }
  }

  public static Schema getNDRInputSchema(String inputTopic) {
    try {
      // Get schema registry URL from configuration
      String schemaRegistryUrl = AppConfig.getSchemaRegistryUrl();
      if (schemaRegistryUrl == null || schemaRegistryUrl.trim().isEmpty()) {
        LOGGER.warn("Schema Registry URL not configured, using default NDR input schema");
        return createDefaultNDRInputSchema();
      }
      
      // Fetch schema from Schema Registry using inputTopic-value pattern
      CachedSchemaRegistryClient schemaRegistryClient = new CachedSchemaRegistryClient(schemaRegistryUrl, 10);
      String subject = inputTopic + "-value";
      Schema inputSchema = new Schema.Parser().parse(schemaRegistryClient.getLatestSchemaMetadata(subject).getSchema());
      LOGGER.info("NDR Input Schema fetched from Schema Registry for subject: {}", subject);
      return inputSchema;
    } catch (Exception e) {
      LOGGER.warn("Failed to fetch NDR input schema from Schema Registry for topic {}, using default: {}", inputTopic, e.getMessage());
      return createDefaultNDRInputSchema();
    }
  }

  private static Schema createDefaultShipmentsFallbackSchema() {
    return SchemaBuilder.record("ShipmentsFallback")
      .fields()
      .requiredString("custom")
      .optionalString("op")
      .optionalLong("ts_ms_source_kafka")
      .optionalLong("ts_ms_merged_kafka")
      .endRecord();
  }

  private static Schema createDefaultNDRFallbackSchema() {
    return SchemaBuilder.record("NDRFallback")
      .fields()
      .requiredString("custom")
      .optionalString("op")
      .optionalLong("ts_ms_source_kafka")
      .optionalLong("ts_ms_merged_kafka")
      .endRecord();
  }

  private static Schema createDefaultNDRInputSchema() {
    return SchemaBuilder.record("NDRInput")
      .fields()
      .optionalString("before")
      .optionalString("after")
      .optionalString("op")
      .optionalLong("ts_ms")
      .endRecord();
  }
}
