package com.example;

import de.javakaffee.kryoserializers.UnmodifiableCollectionsSerializer;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.net.URISyntaxException;
import java.net.URL;
import java.time.Duration;
import java.util.logging.Level;
import java.util.stream.Collectors;
import javax.xml.crypto.Data;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroSerializationSchema;
import org.apache.flink.formats.avro.typeutils.GenericRecordAvroTypeInfo;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Properties;
import java.util.logging.Logger;
import org.jetbrains.annotations.Nullable;


public class DataStreamLiveProd {

    private static final Logger LOGGER = Logger.getLogger(DataStreamLiveProd.class.getName());

    private static Schema outputSchema;

    static {
        try {
           // File outputSchemaFile = new File("/Users/rajatsinha/Desktop/mysql_kafka_stage/mysql_kafka_prod/src/main/resources/outputSchema1.avsc");
            String outputSchemaString = readFileFromResources("outputSchema1.avsc");
           // String outputSchemaString = new String(Files.readAllBytes(outputSchemaFile.toPath()), StandardCharsets.UTF_8);
            outputSchema = new Schema.Parser().parse(outputSchemaString);
            LOGGER.info("Output Schema Leaded Successfully");
        } catch (Exception e) {
            LOGGER.log(Level.SEVERE, "Failed to load output Avro schema", e);
            throw new RuntimeException("Failed to load Avro schema", e);
        }
    }

    private static String readFileFromResources(String fileName) {
        // Get file as InputStream
        InputStream inputStream = DataStreamLiveProd.class.getClassLoader().getResourceAsStream(fileName);
        // Throw an exception if file is not found
        if (inputStream == null) {
            throw new IllegalArgumentException("File not found: " + fileName);
        }
        // Read the file content
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(inputStream, StandardCharsets.UTF_8))) {
            return reader.lines().collect(Collectors.joining("\n"));
        } catch (IOException e) {
            throw new RuntimeException("Error reading file: " + fileName, e);
        }
    }

    public static void main(String[] args) throws Exception {
        try {
            // Set up the execution environment
            LOGGER.info("Initializing the Flink execution environment...");
            Configuration config = new Configuration();
            config.set(PipelineOptions.FORCE_AVRO, Boolean.TRUE);

            StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(config);

            Class<?> unmodColl = Class.forName("java.util.Collections$UnmodifiableCollection");
            env.getConfig().addDefaultKryoSerializer(unmodColl, UnmodifiableCollectionsSerializer.class);
            LOGGER.info("Flink execution environment initialized.");

            LOGGER.info("Loading properties...");
            Properties properties = loadProperties();


            String bootstrapServers = properties.getProperty("bootstrap.servers");
            String schemaRegistryUrl = properties.getProperty("schema.registry.url");
            String inputTopic = "source_multichannel_avro.multichannel.shipments";
            String outputTopic = "merged_stream_pinot";
            String groupId = properties.getProperty("group.id");

            LOGGER.info("Bootstrap Servers: " + bootstrapServers);
            LOGGER.info("Schema Registry URL: " + schemaRegistryUrl);
            LOGGER.info("Kafka Input Topic Name: " + inputTopic);
            LOGGER.info("Kafka Output Topic Name: " + outputTopic);
            LOGGER.info("Consumer Group ID: " + groupId);

            // Initialize Schema Registry Client
            LOGGER.info("Initializing Schema Registry Client...");
            CachedSchemaRegistryClient schemaRegistryClient = new CachedSchemaRegistryClient(schemaRegistryUrl, 10);
            Schema inputSchema;

            try {
                LOGGER.info("Fetching schema from Schema Registry...");
                String subject = inputTopic + "-value";
                inputSchema = new Schema.Parser().parse(schemaRegistryClient.getLatestSchemaMetadata(subject).getSchema());
                LOGGER.info("Full schema fetched successfully: " + inputSchema.toString());
            } catch (Exception e) {
                LOGGER.log(Level.SEVERE, "Failed to fetch schema from Schema Registry", e);
                throw new RuntimeException("Failed to fetch schema from Schema Registry. Check subject name and registry URL.", e);
            }

            // Set up the Kafka source
            LOGGER.info("Setting up the Kafka source...");
            KafkaSource<GenericRecord> source = KafkaSource.<GenericRecord>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(inputTopic)
                .setGroupId(groupId)
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(
                    ConfluentRegistryAvroDeserializationSchema.forGeneric(inputSchema, schemaRegistryUrl))
                .build();
            LOGGER.info("Kafka source set up successfully.");

            LOGGER.info("Adding Watermark");
            WatermarkStrategy<GenericRecord> watermarkStrategy = WatermarkStrategy
                .<GenericRecord>forMonotonousTimestamps()
                .withTimestampAssigner((SerializableTimestampAssigner<GenericRecord>) (element, recordTimestamp) -> {
                    // Use the current system time as the event timestamp
                    return System.currentTimeMillis();
                });

            // Add the source to the environment
            LOGGER.info("Adding Kafka source to the Flink execution environment...");
            DataStream<GenericRecord> stream = env.fromSource(source, watermarkStrategy, "Kafka Source");
            LOGGER.info("Kafka source added successfully.");

            DataStream<GenericRecord> enrichedStream = stream
                .keyBy(value -> {
                    GenericRecord after = (GenericRecord) value.get("after");
                    return after.get("id");
                })
                .flatMap(new BatchProcessor())
                .returns(new GenericRecordAvroTypeInfo(outputSchema));

            KafkaSink<GenericRecord> kafkaSink = KafkaSink.<GenericRecord>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(
                    KafkaRecordSerializationSchema.builder()
                        .setTopic(outputTopic)
                        .setValueSerializationSchema(
                            ConfluentRegistryAvroSerializationSchema.forGeneric(
                                outputTopic + "-value", outputSchema, schemaRegistryUrl
                            )
                        )
                        .build()
                )
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();

            // Sink the Avro stream to Kafka
            enrichedStream.sinkTo(kafkaSink);
            LOGGER.info("Avro stream is being written to Kafka.");
            LOGGER.info("Stream processing setup completed.");

            // Execute the Flink job
            LOGGER.info("Starting Flink job execution...");
            env.execute("Flink Kafka Avro Consumer with MySQL Query Integration");
        } catch (Exception e) {
            LOGGER.severe("Error occurred during job execution: " + e.getMessage());
            throw e;
        }
    }

    private static @Nullable Properties loadProperties()
        throws IOException {
        Properties properties = new Properties();
        // properties.load(Files.newInputStream(Paths.get("/Users/rajatsinha/Desktop/mysql_kafka_stage/mysql_kafka_prod/src/main/resources/consumer.properties")));

        // Load the properties file
        try (InputStream input = DataStreamLiveProd.class.getClassLoader().getResourceAsStream("consumer.properties")) {
            if (input == null) {
                System.out.println("Sorry, unable to find consumer.properties");
                return null;
            }
            // Load properties into the Properties object
            properties.load(input);
            // Print all properties
            properties.forEach((key, value) -> System.out.println(key + "=" + value));
            LOGGER.info("Properties loaded successfully.");
        } catch (IOException e) {
            LOGGER.severe("Error loading properties.");
            throw e;
        }
        return properties;
    }
}