package com.shiprocket.flink.util;

import java.nio.ByteBuffer;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroSerializationSchema;
import java.time.ZonedDateTime;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.shiprocket.flink.constants.AppConstants;

/**
 * Custom topic serializer for shipments pipeline
 * Handles serialization of records to different Kafka topics based on conditions
 */
public class ShipmentsTopicSerializer implements KafkaRecordSerializationSchema<GenericRecord> {
    private static final Logger LOGGER = LoggerFactory.getLogger(ShipmentsTopicSerializer.class);

  private final String fallbackTopic;
  private final String topicD0D2;
  private final String topicD3D7;
  private final String topicD8D15;
  private final String topicD16D30;

  private final ConfluentRegistryAvroSerializationSchema<GenericRecord> fallBackSchema;
  private final ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD0D2;
  private final ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD3D7;
  private final ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD8D15;
  private final ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD16D30;

  public ShipmentsTopicSerializer(
      String fallBackTopic,
      String topicD0D2,
      String topicD3D7,
      String topicD8D15,
      String topicD16D30,
      ConfluentRegistryAvroSerializationSchema<GenericRecord> fallBackSchema,
      ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD0D2,
      ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD3D7,
      ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD8D15,
      ConfluentRegistryAvroSerializationSchema<GenericRecord> schemaD16D30) {
    this.fallbackTopic = fallBackTopic;
    this.topicD0D2 = topicD0D2;
    this.topicD3D7 = topicD3D7;
    this.topicD8D15 = topicD8D15;
    this.topicD16D30 = topicD16D30;
    this.fallBackSchema = fallBackSchema;
    this.schemaD0D2 = schemaD0D2;
    this.schemaD3D7 = schemaD3D7;
    this.schemaD8D15 = schemaD8D15;
    this.schemaD16D30 = schemaD16D30;
  }

  @Override
  public ProducerRecord<byte[], byte[]> serialize(GenericRecord element, KafkaSinkContext context, Long timestamp) {
    String selectedTopic;
    byte[] valueBytes;


    GenericRecord custom = element.hasField("custom") ? (GenericRecord) element.get("custom") : null;
    String customFlag = custom != null && custom.get("flag") != null ? custom.get("flag").toString() : null;
    Object keyField;
    if(AppConstants.NO_DB_RECORD_FLAG.equals(customFlag)) {
      selectedTopic = fallbackTopic;
      valueBytes = fallBackSchema.serialize(element);
     if( element.get("after")!=null && ((GenericRecord) element.get("after")).get("id")!=null) {
       keyField = ((GenericRecord) element.get("after")).get("id");
     } else {
       keyField = element.get("before") !=null ? ((GenericRecord) element.get("before")).get("id") : null;
     }
    } else {
      if(element.get("s_created_at") == null){
        return null;
      }
      long ts = DateTimeUtils.getEpochMillis(element.get("s_created_at").toString());
      if (ts == -1) {
        return null; // Invalid timestamp, drop the record
      }
      keyField = element.get("s_id");
      long now = ZonedDateTime.now(AppConstants.IST_ZONE).toInstant().toEpochMilli();
      long ageMillis = now - ts;
      long ageDays = ageMillis / 86400000;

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
    }}

    byte[] keyBytes = null;

    if (keyField instanceof Long) {
      keyBytes = ByteBuffer.allocate(Long.BYTES).putLong((Long) keyField).array();
    }

    return new ProducerRecord<>(selectedTopic, keyBytes, valueBytes);
  }
}
