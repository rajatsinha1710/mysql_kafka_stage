package com.shiprocket.flink.util;

import java.nio.ByteBuffer;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroSerializationSchema;
import java.time.LocalDateTime;
import java.time.ZonedDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import org.apache.avro.util.Utf8;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;


public class DynamicConfluentTopicSerializationSchema implements KafkaRecordSerializationSchema<GenericRecord> {
  private static final Logger LOGGER = LoggerFactory.getLogger(DynamicConfluentTopicSerializationSchema.class.getName());

  private final String topicD0D2;
  private final String topicD3D7;
  private final String topicD8D15;
  private final String topicD16D30;

  private final ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD0D2;
  private final ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD3D7;
  private final ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD8D15;
  private final ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD16D30;

  private static final DateTimeFormatter HUMAN_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
  private static final ZoneId IST_ZONE = ZoneId.of("Asia/Kolkata");


  public DynamicConfluentTopicSerializationSchema(
      String topicD0D2,
      String topicD3D7,
      String topicD8D15,
      String topicD16D30,
      ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD0D2,
      ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD3D7,
      ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD8D15,
      ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD16D30) {
    this.topicD0D2 = topicD0D2;
    this.topicD3D7 = topicD3D7;
    this.topicD8D15 = topicD8D15;
    this.topicD16D30 = topicD16D30;
    this.schemaD0D2 = schemaD0D2;
    this.schemaD3D7 = schemaD3D7;
    this.schemaD8D15 = schemaD8D15;
    this.schemaD16D30 = schemaD16D30;
  }

  @Override
  public ProducerRecord<byte[], byte[]> serialize(GenericRecord element, KafkaSinkContext context, Long timestamp) {
    long ts = getEpochMilli(element);
    if (ts == -1) {
      return null; // Invalid timestamp, drop the record
    }

    long now = ZonedDateTime.now(IST_ZONE).toInstant().toEpochMilli();
    long ageMillis = now - ts;
    long ageDays = ageMillis / 86400000;

    LOGGER.info("ageMillis now(): {}", ageMillis);
    LOGGER.info("ageDays today(): {}", ageDays);

    String selectedTopic;
    byte[] valueBytes;

    if (ageDays <= 2) {
      selectedTopic = topicD0D2;
      valueBytes = schemaD0D2.serialize(element);
    } else if (ageDays <= 7) {
      selectedTopic = topicD3D7;
      valueBytes = schemaD3D7.serialize(element);
    } else if (ageDays <= 15) {
      selectedTopic = topicD8D15;
      valueBytes = schemaD8D15.serialize(element);
    } else if (ageDays <= 30) {
      selectedTopic = topicD16D30;
      valueBytes = schemaD16D30.serialize(element);
    } else {
      return null; // Older than 30 days, drop the record
    }

    byte[] keyBytes = null;
    Object keyField = element.get("s_id");
    if (keyField instanceof Long) {
      keyBytes = ByteBuffer.allocate(Long.BYTES).putLong((Long) keyField).array();
    }

    return new ProducerRecord<>(selectedTopic, keyBytes, valueBytes);
  }

  private long getEpochMilli(GenericRecord element) {
    Object raw = element.get("s_created_at");
    if (!(raw instanceof Utf8)) {
      return -1;
    }
    try {
      String dateStr = raw.toString();
      LocalDateTime ldt = LocalDateTime.parse(dateStr, HUMAN_FORMATTER);
      return ldt.atZone(IST_ZONE).toInstant().toEpochMilli();
    } catch (DateTimeParseException e) {
      return -1;
    }
  }
}
