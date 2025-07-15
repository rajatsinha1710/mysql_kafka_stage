package com.shiprocket.flink.stream;

import com.shiprocket.flink.config.AppConfig;
import com.shiprocket.flink.processor.ShipmentsBatchProcessor;
import com.shiprocket.flink.util.ShipmentsTopicSerializer;
import com.shiprocket.flink.util.SchemaUtil;
import com.shiprocket.flink.util.StreamUtils;
import de.javakaffee.kryoserializers.UnmodifiableCollectionsSerializer;
import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;
import javax.annotation.Nullable;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroSerializationSchema;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.jetbrains.annotations.NotNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.apache.commons.lang3.StringUtils;

import static com.shiprocket.flink.constants.StaticData.getOutputSchema;
import static com.shiprocket.flink.util.SchemaUtil.getFallbackSchema;


public class DataStream {

    private static final Logger LOGGER = LoggerFactory.getLogger(DataStream.class.getName());

    public static void main(String[] args) throws Exception {
        long jobStart = System.currentTimeMillis();

        try {
            LOGGER.info("\n=================== Starting Flink Job ===================");
            
            // Check if shipments pipeline is configured
            if (!isShipmentsPipelineConfigured()) {
                LOGGER.error("Shipments pipeline is not configured in the current environment");
                LOGGER.error("Please configure shipments pipeline in application.properties or use NDR pipeline instead");
                System.exit(1);
            }
            
            Configuration config = new Configuration();
            config.set(PipelineOptions.FORCE_AVRO, Boolean.TRUE);
            config.set(RestOptions.BIND_ADDRESS, "0.0.0.0"); //For running web UI

            StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(config);
            //env.setParallelism(1); // Currently not used due to 1 partition

            Class<?> unmodColl = Class.forName("java.util.Collections$UnmodifiableCollection");
            env.getConfig().addDefaultKryoSerializer(unmodColl, UnmodifiableCollectionsSerializer.class);

            Properties properties = loadProperties();

            if (properties == null) {
                throw new IllegalStateException("Properties could not be loaded. Please check the consumer.properties file.");
            }
            String bootstrapServers = AppConfig.getKafkaBootstrapServers();
            String schemaRegistryUrl = AppConfig.getSchemaRegistryUrl();
            String inputTopic = AppConfig.getInputTopic();
            String fallbackTopic = AppConfig.getFallbackTopic();
            String outputTopic_1 = AppConfig.getOutputTopicD0D2();
            String outputTopic_2 = AppConfig.getOutputTopicD3D7();
            String outputTopic_3 = AppConfig.getOutputTopicD8D15();
            String outputTopic_4 = AppConfig.getOutputTopicD16D30();
            String groupId = AppConfig.getKafkaGroupId();

            LOGGER.info("Connecting to Kafka: BootstrapServers=" + bootstrapServers);
            Schema outputSchema = getOutputSchema();

            // Set up primary stream 
            org.apache.flink.streaming.api.datastream.DataStream<GenericRecord> primaryStream =
                setupStream(env, inputTopic, schemaRegistryUrl, bootstrapServers, groupId, false);

            // Set up fallback stream
            org.apache.flink.streaming.api.datastream.DataStream<GenericRecord> fallbackStream =
                setupStream(env, fallbackTopic, schemaRegistryUrl, bootstrapServers, groupId + "-fallback", true);

            SingleOutputStreamOperator<GenericRecord> mainSO = primaryStream
                .filter(StreamUtils::isValidRecentRecord)
                .keyBy(StreamUtils::getKeyFromRecord)
                .process(new ShipmentsBatchProcessor(false))
                .setParallelism(2);

            // Get side outputs
            org.apache.flink.streaming.api.datastream.DataStream<GenericRecord> primaryEnrichedStream = mainSO.getSideOutput(ShipmentsBatchProcessor.mainOutput);
            org.apache.flink.streaming.api.datastream.DataStream<GenericRecord> fallbackFilteredStream = mainSO.getSideOutput(ShipmentsBatchProcessor.fallOutput);

            SingleOutputStreamOperator<GenericRecord> fallbackSO = fallbackStream
                .filter(StreamUtils::isValidRecentRecord)
                .keyBy(StreamUtils::getKeyFromRecord)
                .process(new ShipmentsBatchProcessor(true))
                .setParallelism(2);

            org.apache.flink.streaming.api.datastream.DataStream<GenericRecord> primaryEnrichedStream2 = fallbackSO.getSideOutput(ShipmentsBatchProcessor.mainOutput);
            org.apache.flink.streaming.api.datastream.DataStream<GenericRecord> fallbackFilteredStream2 = fallbackSO.getSideOutput(ShipmentsBatchProcessor.fallOutput);

            Schema fallbackSchema = getFallbackSchema();

            // Dynamic single filtering
            KafkaSink<GenericRecord> mainSink =
                getGenericRecordKafkaSink(bootstrapServers, fallbackTopic, outputTopic_1, outputTopic_2, outputTopic_3,
                    outputTopic_4, fallbackSchema, schemaRegistryUrl, outputSchema);

            primaryEnrichedStream.sinkTo(mainSink);
            fallbackFilteredStream.sinkTo(mainSink);

            primaryEnrichedStream2.sinkTo(mainSink);
            fallbackFilteredStream2.sinkTo(mainSink);

            LOGGER.info("Kafka sink initialized");

            env.execute("Flink Kafka Avro Consumer with MySQL Query Integration");

        } catch (Exception e) {
            LOGGER.error("Job execution failed: {}", e.getMessage());
            throw e;
        } finally {
            LOGGER.info("=================== Job Ended in " + (System.currentTimeMillis() - jobStart) + " ms ===================");
        }
    }

    /**
     * Check if shipments pipeline is configured
     * @return true if shipments pipeline is configured, false otherwise
     */
    private static boolean isShipmentsPipelineConfigured() {
        try {
            // Check if shipments-related topics are configured
            String inputTopic = AppConfig.getInputTopic();
            String fallbackTopic = AppConfig.getFallbackTopic();
            
            return StringUtils.isNotEmpty(inputTopic) && StringUtils.isNotEmpty(fallbackTopic);
        } catch (Exception e) {
            LOGGER.warn("Error checking shipments pipeline configuration: {}", e.getMessage());
            return false;
        }
    }

    private static KafkaSink<GenericRecord> getGenericRecordKafkaSink(String bootstrapServers, String fallbackTopic,
        String outputTopic_1, String outputTopic_2, String outputTopic_3, String outputTopic_4, Schema fallbackSchema,
        String schemaRegistryUrl, Schema outputSchema) {
        KafkaSink<GenericRecord> mainSink = KafkaSink.<GenericRecord>builder()
            .setBootstrapServers(bootstrapServers)
            .setRecordSerializer(
                new ShipmentsTopicSerializer(
                    fallbackTopic,
                    outputTopic_1,
                    outputTopic_2,
                    outputTopic_3,
                    outputTopic_4,
                    getSchema(fallbackTopic, fallbackSchema, schemaRegistryUrl),
                    getSchema(outputTopic_1, outputSchema, schemaRegistryUrl),
                    getSchema(outputTopic_2, outputSchema, schemaRegistryUrl),
                    getSchema(outputTopic_3, outputSchema, schemaRegistryUrl),
                    getSchema(outputTopic_4, outputSchema, schemaRegistryUrl)
                )
            )
            .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
            .build();
        return mainSink;
    }

    private static org.apache.flink.streaming.api.datastream.DataStream<GenericRecord> setupStream(
        StreamExecutionEnvironment env,
        String topic,
        String schemaRegistryUrl,
        String bootstrapServers,
        String groupId,
        boolean isFallback) {

        Schema schema = isFallback ? getFallbackSchema() : SchemaUtil.getSchema(schemaRegistryUrl, topic);

        KafkaSource<GenericRecord> source = KafkaSource.<GenericRecord>builder()
            .setBootstrapServers(bootstrapServers)
            .setTopics(topic)
            .setGroupId(groupId)
            .setStartingOffsets(getStartingOffsets())
            .setProperty("enable.auto.commit", "true")
            .setProperty("auto.commit.interval.ms", "5000")
            .setProperty("partition.discovery.interval.ms", "10000") // Add partition discovery
            .setValueOnlyDeserializer(ConfluentRegistryAvroDeserializationSchema.forGeneric(schema, schemaRegistryUrl))
            .build();

        return env.fromSource(source, WatermarkStrategy.noWatermarks(), "Kafka Source " + topic);
    }

    private static @NotNull ConfluentRegistryAvroSerializationSchema<GenericRecord> getSchema(
        String topic, Schema outputSchema, String schemaRegistryUrl) {
        return ConfluentRegistryAvroSerializationSchema.forGeneric(
            topic + "-value", outputSchema, schemaRegistryUrl
        );
    }

    private static @Nullable Properties loadProperties() throws IOException {
        Properties properties = new Properties();
        try (InputStream input = DataStream.class.getClassLoader().getResourceAsStream("application.properties")) {
            if (input == null) {
                System.out.println("Sorry, unable to find application.properties");
                return null;
            }
            properties.load(input);
            LOGGER.info("Test properties loaded: " + properties.toString());
        } catch (IOException e) {
            LOGGER.error("Error loading test properties: " + e.getMessage());
            throw e;
        }
        return properties;
    }

    private static OffsetsInitializer getStartingOffsets() {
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
}