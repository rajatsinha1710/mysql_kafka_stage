package com.shiprocket.flink.pipeline;

import org.apache.avro.generic.GenericRecord;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

/**
 * Base interface for all pipeline implementations
 */
public interface BasePipeline {
    
    /**
     * Execute the pipeline
     * @param env StreamExecutionEnvironment
     * @param args Command line arguments
     * @throws Exception if pipeline execution fails
     */
    void execute(StreamExecutionEnvironment env, String[] args) throws Exception;
    
    /**
     * Get the pipeline name for logging and identification
     * @return Pipeline name
     */
    String getPipelineName();
    
    /**
     * Setup the input stream for the pipeline
     * @param env StreamExecutionEnvironment
     * @return DataStream of GenericRecord
     */
    DataStream<GenericRecord> setupInputStream(StreamExecutionEnvironment env);
    
    /**
     * Setup the output sink for the pipeline
     * @return KafkaSink configuration
     */
    org.apache.flink.connector.kafka.sink.KafkaSink<GenericRecord> setupOutputSink();
} 