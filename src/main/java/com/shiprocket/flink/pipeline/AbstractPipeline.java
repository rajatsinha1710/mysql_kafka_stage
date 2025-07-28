package com.shiprocket.flink.pipeline;

import com.shiprocket.flink.config.AppConfig;
import com.shiprocket.flink.util.SchemaUtil;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroSerializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Abstract base class providing common functionality for all pipelines
 * Uses application.properties for configuration
 */
public abstract class AbstractPipeline implements BasePipeline {
    
    protected static final Logger LOGGER = LoggerFactory.getLogger(AbstractPipeline.class);
    
    protected final String bootstrapServers;
    protected final String schemaRegistryUrl;
    protected final String groupId;
    
    public AbstractPipeline() {
        this.bootstrapServers = AppConfig.getKafkaBootstrapServers();
        this.schemaRegistryUrl = AppConfig.getSchemaRegistryUrl();
        this.groupId = AppConfig.getKafkaGroupId();
    }
    
    /**
     * Setup Kafka source for a given topic
     */
    protected DataStream<GenericRecord> setupKafkaSource(StreamExecutionEnvironment env, String topic, String groupId, boolean isFallback) {
        Schema schema = isFallback ? SchemaUtil.getFallbackSchema() : SchemaUtil.getSchema(schemaRegistryUrl, topic);
        
        KafkaSource<GenericRecord> source = KafkaSource.<GenericRecord>builder()
            .setBootstrapServers(bootstrapServers)
            .setTopics(topic)
            .setGroupId(groupId)
            .setStartingOffsets(getStartingOffsets())
            .setProperty("enable.auto.commit", "true")
            .setProperty("auto.commit.interval.ms", "5000")
            .setProperty("partition.discovery.interval.ms", "10000")
            .setValueOnlyDeserializer(ConfluentRegistryAvroDeserializationSchema.forGeneric(schema, schemaRegistryUrl))
            .build();
            
        return env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Source " + topic);
    }
    
    /**
     * Create Kafka sink with custom topic serializer
     */
    protected KafkaSink<GenericRecord> createKafkaSink(String fallbackTopic, String[] outputTopics, 
                                                      Schema fallbackSchema, Schema outputSchema) {
        return KafkaSink.<GenericRecord>builder()
            .setBootstrapServers(bootstrapServers)
            .setRecordSerializer(createTopicSerializer(fallbackTopic, outputTopics, fallbackSchema, outputSchema))
            .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .build();
    }
    
    /**
     * Create topic serializer - to be implemented by subclasses
     */
    protected abstract org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema<GenericRecord> createTopicSerializer(
        String fallbackTopic, String[] outputTopics, Schema fallbackSchema, Schema outputSchema);
    
    /**
     * Get starting offsets based on configuration
     */
    private OffsetsInitializer getStartingOffsets() {
        String startingOffset = AppConfig.getKafkaStartingOffset().toUpperCase();
        
        switch (startingOffset) {
            case "EARLIEST":
                return OffsetsInitializer.earliest();
            case "LATEST":
                return OffsetsInitializer.latest();
            default:
                return OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST);
        }
    }
    
    /**
     * Create schema for a topic
     */
    protected ConfluentRegistryAvroSerializationSchema<GenericRecord> getSchema(String topic, Schema schema) {
        return ConfluentRegistryAvroSerializationSchema.forGeneric(
            topic + "-value", schema, schemaRegistryUrl
        );
    }
} 