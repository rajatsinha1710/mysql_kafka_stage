package com.shiprocket.flink;

import de.javakaffee.kryoserializers.UnmodifiableCollectionsSerializer;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import java.io.IOException;
import java.io.InputStream;
import java.time.Duration;
import java.util.Properties;
import javax.annotation.Nullable;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.ExternalizedCheckpointRetention;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.configuration.RestartStrategyOptions;
import org.apache.flink.configuration.StateBackendOptions;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroSerializationSchema;
import org.apache.flink.formats.avro.typeutils.GenericRecordAvroTypeInfo;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.ExecutionCheckpointingOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import org.apache.kafka.clients.consumer.OffsetResetStrategy;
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
//            config.setString(RestOptions.BIND_ADDRESS, "0.0.0.0"); //For running web UI

//            // ——— Checkpointing ——————————————————————————————————————
//            // 1. Trigger every 60s, exactly-once
//            config.set(ExecutionCheckpointingOptions.CHECKPOINTING_INTERVAL, Duration.ofSeconds(60));
//            config.set(ExecutionCheckpointingOptions.CHECKPOINTING_MODE, CheckpointingMode.EXACTLY_ONCE);
//
//            // 2. Retain externalized checkpoints on cancellation
//            config.set(ExecutionCheckpointingOptions.EXTERNALIZED_CHECKPOINT_RETENTION,
//                ExternalizedCheckpointRetention.RETAIN_ON_CANCELLATION);
//
//            // 3. Use the new “filesystem” storage for both state and checkpoints
//            config.set(CheckpointingOptions.STATE_BACKEND, StateBackendOptions.STATE_BACKEND.defaultValue()); // e.g. "hashmap"
//            config.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
//            config.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, "file:///tmp/flink-checkpoints");
//            // ————————————————————————————————————————————————————————
//
//            // ——— Restart Strategy ————————————————————————————————————
//            // Fixed-delay: 3 attempts, 10s apart
//            config.set(RestartStrategyOptions.RESTART_STRATEGY, "fixed-delay");
//            config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_ATTEMPTS, 3);
//            config.set(RestartStrategyOptions.RESTART_STRATEGY_FIXED_DELAY_DELAY, Duration.ofSeconds(10));
//            // ————————————————————————————————————————————————————————


            StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironment(config);
            //env.setParallelism(1); //TODO


            Class<?> unmodColl = Class.forName("java.util.Collections$UnmodifiableCollection");
            env.getConfig().addDefaultKryoSerializer(unmodColl, UnmodifiableCollectionsSerializer.class);

            Properties properties = loadProperties();

            String bootstrapServers = properties.getProperty("bootstrap.servers");
            String schemaRegistryUrl = properties.getProperty("schema.registry.url");
            String inputTopic = "test_merged_offset"; //todo externalize
            String outputTopic = "merged_stream_V3"; //todo externalize
            String groupId = properties.getProperty("group.id");

            LOGGER.info("Connecting to Kafka: BootstrapServers=" + bootstrapServers);

            Schema inputSchema = getSchema(schemaRegistryUrl, inputTopic);

            KafkaSource<GenericRecord> source = KafkaSource.<GenericRecord>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(inputTopic)
                .setGroupId(groupId)
//                .setStartingOffsets(OffsetsInitializer.earliest())
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.EARLIEST))
                .setProperty("enable.auto.commit","true")
                .setProperty("auto.commit.interval.ms", "5000")
                .setValueOnlyDeserializer(ConfluentRegistryAvroDeserializationSchema.forGeneric(inputSchema, schemaRegistryUrl))
                .build();

            WatermarkStrategy<GenericRecord> watermarkStrategy = WatermarkStrategy
                .<GenericRecord>forMonotonousTimestamps()
                .withTimestampAssigner((SerializableTimestampAssigner<GenericRecord>) (element,
                    recordTimestamp) -> (Long) element.get("ts_ms"));

            org.apache.flink.streaming.api.datastream.DataStream<GenericRecord>
                stream = env.fromSource(source, watermarkStrategy, "Kafka Source");
            LOGGER.info("Kafka source added to stream for topic: " + inputTopic);

            Schema outputSchema = getOutputSchema();
            org.apache.flink.streaming.api.datastream.DataStream<GenericRecord> enrichedStream = stream
                .filter(value -> value.get("op") != null)
                .keyBy(value -> {//TODO Cross check need
                    String operation = value.get("op").toString();
                    GenericRecord record = "d".equals(operation) ? (GenericRecord) value.get("before") : (GenericRecord) value.get("after");
                    return (record != null && record.get("id") != null) ? record.get("id") : "null-key";
                })
                .flatMap(new BatchProcessor()).setParallelism(1)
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

//            org.apache.flink.streaming.api.datastream.DataStream<GenericRecord> finalStream = enrichedStream.map(record -> {
//                record.put("merged_topic_ts_ms", System.currentTimeMillis());
//                return record;
//            }).returns(new GenericRecordAvroTypeInfo(outputSchema));

            enrichedStream.sinkTo(kafkaSink);
            LOGGER.info("Kafka sink initialized for Topic: " + outputTopic);

            env.execute("Flink Kafka Avro Consumer with MySQL Query Integration");

        } catch (Exception e) {
            LOGGER.error("Job execution failed: {}", e.getMessage());
            throw e;
        } finally {
            LOGGER.info("=================== Job Ended in " + (System.currentTimeMillis() - jobStart) + " ms ===================");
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
}