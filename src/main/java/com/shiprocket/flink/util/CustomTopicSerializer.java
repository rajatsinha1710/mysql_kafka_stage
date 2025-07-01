package com.shiprocket.flink.util;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.kafka.clients.producer.ProducerRecord;

/**
 * Base custom topic serializer class
 * Provides common functionality for topic serialization across different pipelines
 */
public abstract class CustomTopicSerializer implements KafkaRecordSerializationSchema<GenericRecord> {
    
    protected final String fallbackTopic;
    protected final String[] outputTopics;
    protected final Schema fallbackSchema;
    protected final Schema outputSchema;
    
    public CustomTopicSerializer(
        String fallbackTopic,
        String[] outputTopics,
        Schema fallbackSchema,
        Schema outputSchema) {
        this.fallbackTopic = fallbackTopic;
        this.outputTopics = outputTopics;
        this.fallbackSchema = fallbackSchema;
        this.outputSchema = outputSchema;
    }
    
    /**
     * Get fallback topic
     */
    public String getFallbackTopic() {
        return fallbackTopic;
    }
    
    /**
     * Get output topics
     */
    public String[] getOutputTopics() {
        return outputTopics;
    }
    
    /**
     * Get fallback schema
     */
    public Schema getFallbackSchema() {
        return fallbackSchema;
    }
    
    /**
     * Get output schema
     */
    public Schema getOutputSchema() {
        return outputSchema;
    }
} 