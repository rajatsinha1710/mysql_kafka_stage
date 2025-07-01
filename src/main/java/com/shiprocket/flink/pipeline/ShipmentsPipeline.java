package com.shiprocket.flink.pipeline;

import com.shiprocket.flink.config.Config;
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
        
        String inputTopic = Config.getInputTopic();
        String fallbackTopic = Config.getFallbackTopic();
        String outputTopic_1 = Config.getOutputTopicD0D2();
        String outputTopic_2 = Config.getOutputTopicD3D7();
        String outputTopic_3 = Config.getOutputTopicD8D15();
        String outputTopic_4 = Config.getOutputTopicD16D30();
        String groupId = Config.getKafkaGroupId();
        
        Schema outputSchema = getOutputSchema();
        Schema fallbackSchema = getFallbackSchema();
        
        // Set up primary stream
        DataStream<GenericRecord> primaryStream = setupKafkaSource(env, inputTopic, groupId, false);
        
        // Set up fallback stream
        DataStream<GenericRecord> fallbackStream = setupKafkaSource(env, fallbackTopic, groupId + "-fallback", true);
        
        // Process primary stream
        SingleOutputStreamOperator<GenericRecord> mainSO = primaryStream
            .filter(StreamUtils::isValidRecentRecord)
            .keyBy(StreamUtils::getKeyFromRecord)
            .process(new ShipmentsBatchProcessor(false))
            .setParallelism(2);
        
        // Get side outputs from primary stream
        DataStream<GenericRecord> primaryEnrichedStream = mainSO.getSideOutput(ShipmentsBatchProcessor.mainOutput);
        DataStream<GenericRecord> fallbackFilteredStream = mainSO.getSideOutput(ShipmentsBatchProcessor.fallOutput);
        
        // Process fallback stream
        SingleOutputStreamOperator<GenericRecord> fallbackSO = fallbackStream
            .filter(StreamUtils::isValidRecentRecord)
            .keyBy(StreamUtils::getKeyFromRecord)
            .process(new ShipmentsBatchProcessor(true))
            .setParallelism(2);
        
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
        String inputTopic = Config.getInputTopic();
        String groupId = Config.getKafkaGroupId();
        return setupKafkaSource(env, inputTopic, groupId, false);
    }
    
    @Override
    public KafkaSink<GenericRecord> setupOutputSink() {
        String fallbackTopic = Config.getFallbackTopic();
        String outputTopic_1 = Config.getOutputTopicD0D2();
        String outputTopic_2 = Config.getOutputTopicD3D7();
        String outputTopic_3 = Config.getOutputTopicD8D15();
        String outputTopic_4 = Config.getOutputTopicD16D30();
        
        return createKafkaSink(
            fallbackTopic, 
            new String[]{outputTopic_1, outputTopic_2, outputTopic_3, outputTopic_4},
            getFallbackSchema(), 
            getOutputSchema()
        );
    }
    
    @Override
    protected com.shiprocket.flink.util.CustomTopicSerializer createTopicSerializer(String fallbackTopic, String[] outputTopics, 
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
} 