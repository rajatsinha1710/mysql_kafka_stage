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

public class DynamicConfluentTopicSerializationSchema implements KafkaRecordSerializationSchema<GenericRecord> {

  private final String outputTopic1;
  private final String outputTopic2;
  private final ConfluentRegistryAvroSerializationSchema<GenericRecord> serializationSchemaTopic1;
  private final ConfluentRegistryAvroSerializationSchema<GenericRecord> serializationSchemaTopic2;

  private static final DateTimeFormatter HUMAN_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
  private static final ZoneId IST_ZONE = ZoneId.of("Asia/Kolkata");
  private static final long cutoffD3;
  private static final long cutoffD7;

  static {
    ZonedDateTime nowIst = ZonedDateTime.now(IST_ZONE);
    cutoffD3 = nowIst.minusDays(3).toInstant().toEpochMilli();
    cutoffD7 = nowIst.minusDays(7).toInstant().toEpochMilli();
  }

  public DynamicConfluentTopicSerializationSchema(String outputTopic1, String outputTopic2,
      ConfluentRegistryAvroSerializationSchema<GenericRecord> serializationSchemaTopic1,
      ConfluentRegistryAvroSerializationSchema<GenericRecord> serializationSchemaTopic2) {
    this.outputTopic1 = outputTopic1;
    this.outputTopic2 = outputTopic2;
    this.serializationSchemaTopic1 = serializationSchemaTopic1;
    this.serializationSchemaTopic2 = serializationSchemaTopic2;
  }

  @Override
  public ProducerRecord<byte[], byte[]> serialize(GenericRecord element, KafkaRecordSerializationSchema.KafkaSinkContext context, Long timestamp) {
    String selectedTopic;
    byte[] valueBytes;

    if (isWithinLast3Days(element)) {
      selectedTopic = outputTopic1;
      valueBytes = serializationSchemaTopic1.serialize(element);
    } else {
      selectedTopic = outputTopic2;
      valueBytes = serializationSchemaTopic2.serialize(element);
    }

    byte[] keyBytes = null;
    Object keyField = element.get("s_id");
    if (keyField instanceof Long) {
      keyBytes = ByteBuffer.allocate(Long.BYTES).putLong((Long) keyField).array();
    }

    return new ProducerRecord<>(selectedTopic, keyBytes, valueBytes);
  }

  private boolean isWithinLast3Days(GenericRecord element) {
    Object raw = element.get("s_created_at");
    if (!(raw instanceof Utf8)) {
      return false;
    }
    try {
      String dateStr = raw.toString();
      LocalDateTime ldt = LocalDateTime.parse(dateStr, HUMAN_FORMATTER);
      long ts = ldt.atZone(IST_ZONE).toInstant().toEpochMilli();
      return ts >= cutoffD3;
    } catch (DateTimeParseException e) {
      return false;
    }
  }
}
