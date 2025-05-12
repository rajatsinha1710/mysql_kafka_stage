package com.shiprocket.flink.stream;

import com.shiprocket.flink.config.Config;
import com.shiprocket.flink.processor.BatchProcessor;
import com.shiprocket.flink.util.CustomTopicSerializer;
import com.shiprocket.flink.util.StreamUtils;
import de.javakaffee.kryoserializers.UnmodifiableCollectionsSerializer;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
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
import org.apache.flink.formats.avro.typeutils.GenericRecordAvroTypeInfo;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.jetbrains.annotations.NotNull;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static com.shiprocket.flink.constants.StaticData.getOutputSchema;


public class DataStream {

    private static final Logger LOGGER = LoggerFactory.getLogger(DataStream.class.getName());



    public static void main(String[] args) throws Exception {
        long jobStart = System.currentTimeMillis();

        try {
            LOGGER.info("\n=================== Starting Flink Job ===================");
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
            String bootstrapServers = Config.getKafkaBootstrapServers();
            String schemaRegistryUrl = Config.getSchemaRegistryUrl();
            String inputTopic = Config.getInputTopic();
            String fallbackTopic = Config.getFallbackTopic();
            String outputTopic_1 = Config.getOutputTopicD0D2();
            String outputTopic_2 = Config.getOutputTopicD3D7();
            String outputTopic_3 = Config.getOutputTopicD8D15();
            String outputTopic_4 = Config.getOutputTopicD16D30();
            String groupId = Config.getKafkaGroupId();

            LOGGER.info("Connecting to Kafka: BootstrapServers=" + bootstrapServers);
            Schema outputSchema = getOutputSchema();
            
            // Set up primary stream 
            org.apache.flink.streaming.api.datastream.DataStream<GenericRecord> primaryStream = 
                setupStream(env, inputTopic, schemaRegistryUrl, bootstrapServers, groupId, false);

            // Set up fallback stream 
            org.apache.flink.streaming.api.datastream.DataStream<GenericRecord> fallbackStream = 
                setupStream(env, fallbackTopic, schemaRegistryUrl, bootstrapServers, groupId + "-fallback", true);

            // Process primary and fallback streams separately
            org.apache.flink.streaming.api.datastream.DataStream<GenericRecord> primaryEnrichedStream = primaryStream
                .filter(StreamUtils::isValidRecentRecord)
                .keyBy(StreamUtils::getKeyFromRecord)
                .flatMap(new BatchProcessor(false))
                .setParallelism(1)
                .returns(new GenericRecordAvroTypeInfo(outputSchema));

            org.apache.flink.streaming.api.datastream.DataStream<GenericRecord> fallbackEnrichedStream = fallbackStream
                .filter(StreamUtils::isValidRecentRecord)
                .keyBy(StreamUtils::getKeyFromRecord)
                .flatMap(new BatchProcessor(true))
                .setParallelism(1)
                .returns(new GenericRecordAvroTypeInfo(outputSchema));

            // Union the enriched streams after processing
            org.apache.flink.streaming.api.datastream.DataStream<GenericRecord> enrichedStream = primaryEnrichedStream
                .union(fallbackEnrichedStream);

            Schema fallbackSchema = getFallbackSchema();
            // Dynamic single filtering
            KafkaSink<GenericRecord> mainSink = KafkaSink.<GenericRecord>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(
                    new CustomTopicSerializer(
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

            enrichedStream.sinkTo(mainSink);

            LOGGER.info("Kafka sink initialized for Topic: {} and {} ", outputTopic_1, outputTopic_2);

            env.execute("Flink Kafka Avro Consumer with MySQL Query Integration");

        } catch (Exception e) {
            LOGGER.error("Job execution failed: {}", e.getMessage());
            throw e;
        } finally {
            LOGGER.info("=================== Job Ended in " + (System.currentTimeMillis() - jobStart) + " ms ===================");
        }
    }

    private static org.apache.flink.streaming.api.datastream.DataStream<GenericRecord> setupStream(
            StreamExecutionEnvironment env, 
            String topic, 
            String schemaRegistryUrl, 
            String bootstrapServers,
            String groupId,
            boolean isFallback) {
        
        Schema schema = isFallback ? getFallbackSchema() : getSchema(schemaRegistryUrl, topic);
        
        KafkaSource<GenericRecord> source = KafkaSource.<GenericRecord>builder()
            .setBootstrapServers(bootstrapServers)
            .setTopics(topic)
            .setGroupId(groupId)
            .setStartingOffsets(getStartingOffsets())
            .setProperty("enable.auto.commit", "true")
            .setProperty("auto.commit.interval.ms", "5000")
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

    public static Schema getFallbackSchema() {
        try (InputStream input = DataStream.class.getClassLoader().getResourceAsStream("fallbackSchema.avsc")) {
            return new Schema.Parser().parse(input);
        } catch (IOException e) {
            throw new RuntimeException("Failed to load fallback schema", e);
        }
    }

    private static Schema getSchema(String schemaRegistryUrl, String inputTopic) {
        CachedSchemaRegistryClient schemaRegistryClient = new CachedSchemaRegistryClient(schemaRegistryUrl, 10);
        Schema inputSchema;
        long schemaFetchStart = System.currentTimeMillis();
        try {
            String subject = inputTopic + "-value";
            inputSchema = new Schema.Parser().parse(schemaRegistryClient.getLatestSchemaMetadata(subject).getSchema());
            LOGGER.info("Kafka Schema fetched in " + (System.currentTimeMillis() - schemaFetchStart) + " ms.");
        } catch (Exception e) {
            LOGGER.error("Failed to fetch schema from Schema Registry", e);
            throw new RuntimeException("Schema fetch failed", e);
        }
        return inputSchema;
    }

    private static @Nullable Properties loadProperties() throws IOException {
        Properties properties = new Properties();
        try (InputStream input = DataStream.class.getClassLoader().getResourceAsStream("consumer.properties")) {
            if (input == null) {
                System.out.println("Sorry, unable to find consumer.properties");
                return null;
            }
            properties.load(input);
            LOGGER.info("Properties loaded: " + properties.toString());
        } catch (IOException e) {
            LOGGER.error("Error loading properties: " + e.getMessage());
            throw e;
        }
        return properties;
    }

    private static OffsetsInitializer getStartingOffsets() {
        String startingOffset = Config.getKafkaStartingOffset().toUpperCase();
        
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