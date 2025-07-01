package com.shiprocket.flink.pipeline;

import com.shiprocket.flink.config.NDRConfig;
import com.shiprocket.flink.processor.NDRBatchProcessor;
import com.shiprocket.flink.util.NDRTopicSerializer;
import com.shiprocket.flink.util.StreamUtils;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.common.KafkaFuture;

import java.util.Arrays;
import java.util.Properties;
import java.util.concurrent.ExecutionException;

import static com.shiprocket.flink.constants.StaticData.getNDROutputSchema;
import static com.shiprocket.flink.util.SchemaUtil.getNDRFallbackSchema;

/**
 * NDR pipeline implementation
 */
public class NDRPipeline extends AbstractPipeline {
    
    @Override
    public String getPipelineName() {
        return "NDRPipeline";
    }
    
    @Override
    public void execute(StreamExecutionEnvironment env, String[] args) throws Exception {
        LOGGER.info("Starting NDR Pipeline...");
        
        String inputTopic = NDRConfig.getNDRInputTopic();
        String fallbackTopic = NDRConfig.getNDRFallbackTopic();
        String outputTopicD0D2 = NDRConfig.getNDROutputTopicD0D2();
        String outputTopicD3D7 = NDRConfig.getNDROutputTopicD3D7();
        String outputTopicD8D15 = NDRConfig.getNDROutputTopicD8D15();
        String outputTopicD16D30 = NDRConfig.getNDROutputTopicD16D30();
        String groupId = NDRConfig.getNDRKafkaGroupId();
        
        Schema outputSchema = getNDROutputSchema();
        Schema fallbackSchema = getNDRFallbackSchema();
        
        // Set up primary stream
        DataStream<GenericRecord> primaryStream = setupKafkaSource(env, inputTopic, groupId, false);
        
        // Set up fallback stream
        DataStream<GenericRecord> fallbackStream = setupKafkaSource(env, fallbackTopic, groupId + "-fallback", true);
        
        // Calculate optimal parallelism for better Kafka partition utilization
        int primaryParallelism = calculateOptimalParallelism(inputTopic);
        int fallbackParallelism = calculateOptimalParallelism(fallbackTopic);
        
        // Process primary stream with NDR-specific keying
        SingleOutputStreamOperator<GenericRecord> mainSO = primaryStream
            .filter(StreamUtils::isValidRecentRecord)
            .keyBy(StreamUtils::getNDRKeyFromRecord)
            .process(new NDRBatchProcessor(false))
            .setParallelism(primaryParallelism);
        
        // Get side outputs from primary stream
        DataStream<GenericRecord> primaryEnrichedStream = mainSO.getSideOutput(NDRBatchProcessor.mainOutput);
        DataStream<GenericRecord> fallbackFilteredStream = mainSO.getSideOutput(NDRBatchProcessor.fallOutput);
        
        // Process fallback stream with NDR-specific keying
        SingleOutputStreamOperator<GenericRecord> fallbackSO = fallbackStream
            .filter(StreamUtils::isValidRecentRecord)
            .keyBy(StreamUtils::getNDRKeyFromRecord)
            .process(new NDRBatchProcessor(true))
            .setParallelism(fallbackParallelism);
        
        // Get side outputs from fallback stream
        DataStream<GenericRecord> primaryEnrichedStream2 = fallbackSO.getSideOutput(NDRBatchProcessor.mainOutput);
        DataStream<GenericRecord> fallbackFilteredStream2 = fallbackSO.getSideOutput(NDRBatchProcessor.fallOutput);
        
        // Create sink with date-wise routing
        KafkaSink<GenericRecord> mainSink = createNDRKafkaSink(
            fallbackTopic, 
            outputTopicD0D2,
            outputTopicD3D7,
            outputTopicD8D15,
            outputTopicD16D30,
            fallbackSchema, 
            outputSchema
        );
        
        // Connect streams to sink
        primaryEnrichedStream.sinkTo(mainSink);
        fallbackFilteredStream.sinkTo(mainSink);
        primaryEnrichedStream2.sinkTo(mainSink);
        fallbackFilteredStream2.sinkTo(mainSink);
        
        LOGGER.info("NDR Pipeline setup completed");
        
        // Execute the Flink streaming job
        LOGGER.info("Starting NDR Pipeline Flink job...");
        env.execute("NDR Pipeline Job");
        LOGGER.info("NDR Pipeline Flink job completed");
    }
    
    @Override
    public DataStream<GenericRecord> setupInputStream(StreamExecutionEnvironment env) {
        String inputTopic = NDRConfig.getNDRInputTopic();
        String groupId = NDRConfig.getNDRKafkaGroupId();
        return setupKafkaSource(env, inputTopic, groupId, false);
    }
    
    @Override
    public KafkaSink<GenericRecord> setupOutputSink() {
        String fallbackTopic = NDRConfig.getNDRFallbackTopic();
        String outputTopicD0D2 = NDRConfig.getNDROutputTopicD0D2();
        String outputTopicD3D7 = NDRConfig.getNDROutputTopicD3D7();
        String outputTopicD8D15 = NDRConfig.getNDROutputTopicD8D15();
        String outputTopicD16D30 = NDRConfig.getNDROutputTopicD16D30();
        
        return createNDRKafkaSink(
            fallbackTopic, 
            outputTopicD0D2,
            outputTopicD3D7,
            outputTopicD8D15,
            outputTopicD16D30,
            getNDRFallbackSchema(), 
            getNDROutputSchema()
        );
    }
    
    /**
     * Create NDR-specific Kafka sink with date-wise routing
     */
    private KafkaSink<GenericRecord> createNDRKafkaSink(String fallbackTopic, 
                                                       String outputTopicD0D2,
                                                       String outputTopicD3D7,
                                                       String outputTopicD8D15,
                                                       String outputTopicD16D30,
                                                       Schema fallbackSchema, 
                                                       Schema outputSchema) {
        NDRTopicSerializer serializer = new NDRTopicSerializer(
            fallbackTopic,
            outputTopicD0D2,
            outputTopicD3D7,
            outputTopicD8D15,
            outputTopicD16D30,
            getSchema(fallbackTopic, fallbackSchema),
            getSchema(outputTopicD0D2, outputSchema),
            getSchema(outputTopicD3D7, outputSchema),
            getSchema(outputTopicD8D15, outputSchema),
            getSchema(outputTopicD16D30, outputSchema)
        );
        
        return KafkaSink.<GenericRecord>builder()
            .setBootstrapServers(bootstrapServers)
            .setRecordSerializer(serializer)
            .build();
    }
    
    @Override
    protected com.shiprocket.flink.util.CustomTopicSerializer createTopicSerializer(String fallbackTopic, String[] outputTopics, 
                                                        Schema fallbackSchema, Schema outputSchema) {
        // This method is not used for NDR pipeline, but kept for compatibility
        return null;
    }
    
    /**
     * Calculate optimal parallelism based on Kafka partition count
     * This ensures we leverage all available Kafka partitions for maximum parallelism
     */
    private int calculateOptimalParallelism(String topic) {
        AdminClient adminClient = null;
        try {
            // Get configured parallelism and max parallelism limits
            int configuredParallelism = NDRConfig.getNDRParallelism();
            int maxParallelism = NDRConfig.getNDRMaxParallelism();
            
            // Create Kafka AdminClient to get partition count
            Properties props = new Properties();
            props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            props.put(AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
            props.put(AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "15000");
            
            adminClient = AdminClient.create(props);
            
            // Get topic description
            KafkaFuture<TopicDescription> future = adminClient.describeTopics(Arrays.asList(topic)).values().get(topic);
            TopicDescription description = future.get();
            int partitionCount = description.partitions().size();
            
            // Calculate optimal parallelism
            int optimalParallelism = Math.min(configuredParallelism, partitionCount);
            optimalParallelism = Math.min(optimalParallelism, maxParallelism);
            
            LOGGER.info("Topic '{}' has {} partitions. Configured parallelism: {}, Max parallelism: {}, Using: {}", 
                       topic, partitionCount, configuredParallelism, maxParallelism, optimalParallelism);
            
            return optimalParallelism;
            
        } catch (ExecutionException e) {
            LOGGER.warn("Failed to get partition count for topic '{}' due to execution error: {}. Using configured parallelism: {}", 
                       topic, e.getMessage(), NDRConfig.getNDRParallelism());
            return NDRConfig.getNDRParallelism();
        } catch (Exception e) {
            LOGGER.warn("Failed to calculate optimal parallelism for topic '{}': {}. Using configured parallelism: {}", 
                       topic, e.getMessage(), NDRConfig.getNDRParallelism());
            return NDRConfig.getNDRParallelism();
        } finally {
            if (adminClient != null) {
                try {
                    adminClient.close();
                } catch (Exception e) {
                    LOGGER.warn("Error closing Kafka AdminClient: {}", e.getMessage());
                }
            }
        }
    }
} 