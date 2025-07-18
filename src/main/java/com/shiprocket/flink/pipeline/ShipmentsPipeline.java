package com.shiprocket.flink.pipeline;

import com.shiprocket.flink.config.AppConfig;
import com.shiprocket.flink.processor.ShipmentsBatchProcessor;
import com.shiprocket.flink.util.ShipmentsTopicSerializer;
import com.shiprocket.flink.util.StreamUtils;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import static com.shiprocket.flink.constants.StaticData.getOutputSchema;
import static com.shiprocket.flink.util.SchemaUtil.getFallbackSchema;

/**
 * Shipments pipeline implementation
 */
public class ShipmentsPipeline extends AbstractPipeline {
    
    @Override
    public String getPipelineName() {
        return "ShipmentsPipeline";
    }
    
    @Override
    public void execute(StreamExecutionEnvironment env, String[] args) throws Exception {
        LOGGER.info("Starting Shipments Pipeline...");
        
        String inputTopic = AppConfig.getInputTopic();
        String fallbackTopic = AppConfig.getFallbackTopic();
        String outputTopic_1 = AppConfig.getOutputTopicD0D2();
        String outputTopic_2 = AppConfig.getOutputTopicD3D7();
        String outputTopic_3 = AppConfig.getOutputTopicD8D15();
        String outputTopic_4 = AppConfig.getOutputTopicD16D30();
        String groupId = AppConfig.getKafkaGroupId();
        
        Schema outputSchema = getOutputSchema();
        Schema fallbackSchema = getFallbackSchema();
        
        // Calculate optimal parallelism for both streams
        int primaryParallelism = calculateOptimalParallelism(inputTopic);
        int fallbackParallelism = calculateOptimalParallelism(fallbackTopic);
        
        // Set up primary stream
        DataStream<GenericRecord> primaryStream = setupKafkaSource(env, inputTopic, groupId, false);
        
        // Set up fallback stream
        DataStream<GenericRecord> fallbackStream = setupKafkaSource(env, fallbackTopic, groupId + "-fallback", true);
        
        // Process primary stream
        SingleOutputStreamOperator<GenericRecord> mainSO = primaryStream
            .filter(StreamUtils::isValidRecentRecord)
            .keyBy(StreamUtils::getKeyFromRecord)
            .process(new ShipmentsBatchProcessor(false))
            .setParallelism(primaryParallelism);
        
        // Get side outputs from primary stream
        DataStream<GenericRecord> primaryEnrichedStream = mainSO.getSideOutput(ShipmentsBatchProcessor.mainOutput);
        DataStream<GenericRecord> fallbackFilteredStream = mainSO.getSideOutput(ShipmentsBatchProcessor.fallOutput);
        
        // Process fallback stream
        SingleOutputStreamOperator<GenericRecord> fallbackSO = fallbackStream
            .filter(StreamUtils::isValidRecentRecord)
            .keyBy(StreamUtils::getKeyFromRecord)
            .process(new ShipmentsBatchProcessor(true))
            .setParallelism(fallbackParallelism);
        
        // Get side outputs from fallback stream
        DataStream<GenericRecord> primaryEnrichedStream2 = fallbackSO.getSideOutput(ShipmentsBatchProcessor.mainOutput);
        DataStream<GenericRecord> fallbackFilteredStream2 = fallbackSO.getSideOutput(ShipmentsBatchProcessor.fallOutput);
        
        // Create sink
        KafkaSink<GenericRecord> mainSink = createKafkaSink(
            fallbackTopic, 
            new String[]{outputTopic_1, outputTopic_2, outputTopic_3, outputTopic_4},
            fallbackSchema, 
            outputSchema
        );
        
        // Connect streams to sink
        primaryEnrichedStream.sinkTo(mainSink);
        fallbackFilteredStream.sinkTo(mainSink);
        primaryEnrichedStream2.sinkTo(mainSink);
        fallbackFilteredStream2.sinkTo(mainSink);
        
        LOGGER.info("Shipments Pipeline setup completed");
        
        // Execute the Flink streaming job
        LOGGER.info("Starting Shipments Pipeline Flink job...");
        env.execute("Shipments Pipeline Job");
        LOGGER.info("Shipments Pipeline Flink job completed");
    }
    
    @Override
    public DataStream<GenericRecord> setupInputStream(StreamExecutionEnvironment env) {
        String inputTopic = AppConfig.getInputTopic();
        String groupId = AppConfig.getKafkaGroupId();
        return setupKafkaSource(env, inputTopic, groupId, false);
    }
    
    @Override
    public KafkaSink<GenericRecord> setupOutputSink() {
        String fallbackTopic = AppConfig.getFallbackTopic();
        String outputTopic_1 = AppConfig.getOutputTopicD0D2();
        String outputTopic_2 = AppConfig.getOutputTopicD3D7();
        String outputTopic_3 = AppConfig.getOutputTopicD8D15();
        String outputTopic_4 = AppConfig.getOutputTopicD16D30();
        
        return createKafkaSink(
            fallbackTopic, 
            new String[]{outputTopic_1, outputTopic_2, outputTopic_3, outputTopic_4},
            getFallbackSchema(), 
            getOutputSchema()
        );
    }
    
    @Override
    protected org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema<GenericRecord> createTopicSerializer(String fallbackTopic, String[] outputTopics, 
                                                        Schema fallbackSchema, Schema outputSchema) {
        return new ShipmentsTopicSerializer(
            fallbackTopic,
            outputTopics[0], // outputTopic_1
            outputTopics[1], // outputTopic_2
            outputTopics[2], // outputTopic_3
            outputTopics[3], // outputTopic_4
            getSchema(fallbackTopic, fallbackSchema),
            getSchema(outputTopics[0], outputSchema),
            getSchema(outputTopics[1], outputSchema),
            getSchema(outputTopics[2], outputSchema),
            getSchema(outputTopics[3], outputSchema)
        );
    }

    /**
     * Calculate optimal parallelism based on Kafka partition count
     * This ensures we leverage all available Kafka partitions for maximum parallelism
     */
    private int calculateOptimalParallelism(String topic) {
        org.apache.kafka.clients.admin.AdminClient adminClient = null;
        try {
            // Get configured parallelism and max parallelism limits
            int configuredParallelism = AppConfig.getShipmentsParallelism();
            int maxParallelism = AppConfig.getShipmentsMaxParallelism();
            
            // Create Kafka AdminClient to get partition count
            java.util.Properties props = new java.util.Properties();
            props.put(org.apache.kafka.clients.admin.AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            props.put(org.apache.kafka.clients.admin.AdminClientConfig.REQUEST_TIMEOUT_MS_CONFIG, "10000");
            props.put(org.apache.kafka.clients.admin.AdminClientConfig.DEFAULT_API_TIMEOUT_MS_CONFIG, "15000");
            
            adminClient = org.apache.kafka.clients.admin.AdminClient.create(props);
            
            // Get topic description
            java.util.concurrent.Future<org.apache.kafka.clients.admin.TopicDescription> future = adminClient.describeTopics(java.util.Arrays.asList(topic)).values().get(topic);
            org.apache.kafka.clients.admin.TopicDescription description = future.get();
            int partitionCount = description.partitions().size();
            
            // Calculate optimal parallelism
            int optimalParallelism = Math.min(configuredParallelism, partitionCount);
            optimalParallelism = Math.min(optimalParallelism, maxParallelism);
            
            LOGGER.info("Topic '{}' has {} partitions. Configured parallelism: {}, Max parallelism: {}, Using: {}", 
                       topic, partitionCount, configuredParallelism, maxParallelism, optimalParallelism);
            
            return optimalParallelism;
            
        } catch (java.util.concurrent.ExecutionException e) {
            LOGGER.warn("Failed to get partition count for topic '{}' due to execution error: {}. Using configured parallelism: {}", 
                       topic, e.getMessage(), AppConfig.getShipmentsParallelism());
            return AppConfig.getShipmentsParallelism();
        } catch (Exception e) {
            LOGGER.warn("Failed to calculate optimal parallelism for topic '{}': {}. Using configured parallelism: {}", 
                       topic, e.getMessage(), AppConfig.getShipmentsParallelism());
            return AppConfig.getShipmentsParallelism();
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