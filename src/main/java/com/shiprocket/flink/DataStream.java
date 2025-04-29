package com.shiprocket.flink;

import com.shiprocket.flink.util.DynamicConfluentTopicSerializationSchema;
import de.javakaffee.kryoserializers.UnmodifiableCollectionsSerializer;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import java.io.IOException;
import java.io.InputStream;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeParseException;
import java.util.Properties;
import javax.annotation.Nullable;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.configuration.RestOptions;
import org.apache.flink.connector.base.DeliveryGuarantee;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroSerializationSchema;
import org.apache.flink.formats.avro.typeutils.GenericRecordAvroTypeInfo;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static com.shiprocket.flink.constants.StaticData.getOutputSchema;


public class DataStream {

    private static final Logger LOGGER = LoggerFactory.getLogger(DataStream.class.getName());
    private static final DateTimeFormatter HUMAN_FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
    private static final ZoneId IST_ZONE = ZoneId.of("Asia/Kolkata");



    public static void main(String[] args) throws Exception {
        long jobStart = System.currentTimeMillis();

        try {
            LOGGER.info("\n=================== Starting Flink Job ===================");
            Configuration config = new Configuration();
            config.set(PipelineOptions.FORCE_AVRO, Boolean.TRUE);
            config.setString(RestOptions.BIND_ADDRESS, "0.0.0.0"); //For running web UI

            StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(config);
            //env.setParallelism(1); //TODO


            Class<?> unmodColl = Class.forName("java.util.Collections$UnmodifiableCollection");
            env.getConfig().addDefaultKryoSerializer(unmodColl, UnmodifiableCollectionsSerializer.class);

            Properties properties = loadProperties();

            String bootstrapServers = properties.getProperty("bootstrap.servers");
            String schemaRegistryUrl = properties.getProperty("schema.registry.url");
            String inputTopic = "test_merged_offset"; //todo externalize
            String outputTopic_1 = "merged_D0_D3_Online"; //todo externalize
            String outputTopic_2 = "merged_D4_D7_Offline";
            String groupId = properties.getProperty("group.id");

            LOGGER.info("Connecting to Kafka: BootstrapServers=" + bootstrapServers);

            Schema inputSchema = getSchema(schemaRegistryUrl, inputTopic);

            KafkaSource<GenericRecord> source = KafkaSource.<GenericRecord>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(inputTopic)
                .setGroupId(groupId)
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

            // compute “now” in IST
            ZonedDateTime nowIst = ZonedDateTime.now(IST_ZONE);

            // subtract days in IST, then convert to UTC‐epoch ms
            long cutoffD3 = nowIst
                .minusDays(3)
                .toInstant()
                .toEpochMilli();

            long cutoffD7 = nowIst
                .minusDays(7)
                .toInstant()
                .toEpochMilli();

            //Creating two sub-streams for created_at filtering
            // D0–D3 (last 3 days IST)
//            org.apache.flink.streaming.api.datastream.DataStream<GenericRecord> streamD0D3 = enrichedStream
//                .filter(rec -> {
//                    Object raw = rec.get("s_created_at");
//                    if (!(raw instanceof Utf8)) return false;
//                    try {
//                        String dateStr = raw.toString();
//                        LocalDateTime ldt = LocalDateTime.parse(dateStr, HUMAN_FORMATTER);
//                        long ts = ldt.atZone(IST_ZONE).toInstant().toEpochMilli();
//                        return ts >= cutoffD3;
//                    } catch (DateTimeParseException e) {
//                        return false;
//                    }
//                })
//                .returns(new GenericRecordAvroTypeInfo(outputSchema));
//
//
//            // D4–D7 (days 4–7 IST)
//            org.apache.flink.streaming.api.datastream.DataStream<GenericRecord> streamD4D7 = enrichedStream
//                .filter(rec -> {
//                    Object raw = rec.get("s_created_at");
//                    if (!(raw instanceof Utf8)) return false;
//                    try {
//                        String dateStr = raw.toString();
//                        LocalDateTime ldt = LocalDateTime.parse(dateStr, HUMAN_FORMATTER);
//                        long ts = ldt.atZone(IST_ZONE).toInstant().toEpochMilli();
//                        return ts < cutoffD3 && ts >= cutoffD7;
//                    } catch (DateTimeParseException e) {
//                        return false;
//                    }
//                })
//                .returns(new GenericRecordAvroTypeInfo(outputSchema));

            // Dynamic single filtering
            KafkaSink<GenericRecord> mainSink = KafkaSink.<GenericRecord>builder()
                .setBootstrapServers(bootstrapServers)
                .setRecordSerializer(
                    new DynamicConfluentTopicSerializationSchema(
                        outputTopic_1,
                        outputTopic_2,
                        ConfluentRegistryAvroSerializationSchema.forGeneric(
                            outputTopic_1 + "-value", outputSchema, schemaRegistryUrl
                        ),
                        ConfluentRegistryAvroSerializationSchema.forGeneric(
                            outputTopic_2 + "-value", outputSchema, schemaRegistryUrl
                        )
                    )
                )
                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                .build();
//
//            //sink  for D0 - D3
//            KafkaSink<GenericRecord> sinkD0D3 = KafkaSink.<GenericRecord>builder()
//                .setBootstrapServers(bootstrapServers)
//                .setRecordSerializer(
//                    KafkaRecordSerializationSchema.builder()
//                        .setTopic(outputTopic_1)
//                        .setValueSerializationSchema(
//                            ConfluentRegistryAvroSerializationSchema.forGeneric(
//                                outputTopic_1 + "-value", outputSchema, schemaRegistryUrl
//                            )
//                        )
//                        .build()
//                )
//                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
//                .build();
//
//            //sink for D4 - D7
//            KafkaSink<GenericRecord> sinkD4D7 = KafkaSink.<GenericRecord>builder()
//                .setBootstrapServers(bootstrapServers)
//                .setRecordSerializer(
//                    KafkaRecordSerializationSchema.builder()
//                        .setTopic(outputTopic_2)
//                        .setValueSerializationSchema(
//                            ConfluentRegistryAvroSerializationSchema.forGeneric(
//                                outputTopic_2 + "-value", outputSchema, schemaRegistryUrl
//                            )
//                        )
//                        .build()
//                )
//                .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
//                .build();

//            streamD0D3.sinkTo(sinkD0D3);
//
//            streamD4D7.sinkTo(sinkD4D7);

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