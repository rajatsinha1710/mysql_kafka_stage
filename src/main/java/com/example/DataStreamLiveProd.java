package com.example;

import de.javakaffee.kryoserializers.UnmodifiableCollectionsSerializer;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import java.time.Duration;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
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
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.time.Instant;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.logging.Logger;
import org.apache.flink.util.Collector;

import static org.apache.flink.api.common.eventtime.WatermarkStrategy.forBoundedOutOfOrderness;


public class DataStreamLiveProd {

    private static final Logger LOGGER = Logger.getLogger(DataStreamLiveProd.class.getName());

    // Shipment topic fields (Kafka)
    private static final List<String> SHIPMENT_TOPIC_FIELDS = Arrays.asList(
            "id",
            "order_id",
            "company_id",
            "channel_id",
            "invoice_no",
            "encrypt_invoice_name",
            "invoice_date",
            "courier",
            "sr_courier_id",
            "awb",
            "entry_tax",
            "awb_assign_date",
            "method",
            "channel_shipment_id",
            "weight",
            "dimensions",
            "volumetric_weight",
            "quantity",
            "cost",
            "tax",
            "cod_charges",
            "total",
            "seller_address",
            "pickup_address_id",
            "shipping_address",
            "customer_details",
            "isd_code",
            "status",
            "state_type",
            "sub_status",
            "status_code",
            "shipment_zone"
    );

    // ORDER table fields (MySQL)
    private static final List<String> ORDERS_TABLE_FIELDS = Arrays.asList(
            "company_id",
            "channel_id",
            "expedited",
            "shipping_method",
            "sla",
            "channel_order_id",
            "customer_name",
            "payment_method",
            "payment_status",
            "currency",
            "exchange_rate_usd",
            "exchange_rate_inr",
            "discount",
            "net_total",
            "total",
            "tax",
            "status",
            "status_code"
    );

    // Orders table fields (MySQL)
    private static final List<String> AWBS_TABLE_FIELDS = Arrays.asList(
            "id",
            "courier_company_id",
            "awb_code",
            "cod",
            "order_id",
            "shipment_id",
            "awb_code_status",
            "applied_weight",
            "charged_weight",
            "billed_weight",
            "applied_weight_amount",
            "charge_weight_amount",
            "billed_weight_amount",
            "is_charge_deducted",
            "partially_billed",
            "company_id",
            "company_address_id",
            "freight_percentage",
            "flat_charges",
            "routing_code",
            "paid_status",
            "paid_against_balance",
            "return_awb_code",
            "manually_shipped",
            "manually_delivered",
            "status"
    );

    // AWB Rates table fields (MySQL)
    private static final List<String> AWB_RATES_TABLE_FIELDS = Arrays.asList(
        "awb_id",
        "uid",
        "is_domestic",
        "shipping_rate_per_half_kg",
        "shipping_rate_per_another_half_kg",
        "rto_rate_per_half_kg",
        "cod_charges",
        "declared_value",
        "entry_tax",
        "applicable_reverse_entry_tax",
        "cod_multiplier",
        "plan_id",
        "pickup_postcode",
        "delivery_postcode",
        "zone",
        "plan_id"
    );

    private static final int BATCH_SIZE_LIMIT = 10;
    private static final long TIMEOUT_LIMIT_MS = 2000;

    private static Schema outputSchema;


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

            // Load properties
            LOGGER.info("Loading properties...");
            Properties properties = new Properties();
            properties.load(Files.newInputStream(Paths.get("/Users/rajatsinha/Desktop/mysql_kafka_stage/mysql_kafka_prod/src/main/resources/consumer.properties")));
            LOGGER.info("Properties loaded successfully.");


            String bootstrapServers = properties.getProperty("bootstrap.servers");
            String schemaRegistryUrl = properties.getProperty("schema.registry.url");
            String inputTopic = "source_multichannel_avro.multichannel.shipments";
            String outputTopic = "merged_stream_pinot";
            String groupId = properties.getProperty("group.id");


//            String saslMechanism = properties.getProperty("sasl.mechanism");
//            String securityProtocol = properties.getProperty("security.protocol");
//
//            LOGGER.info("SASL Mechanism: " + saslMechanism);
//            LOGGER.info("Security Protocol: " + securityProtocol);

            // Do not log the password, just the other properties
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
                LOGGER.severe("Failed to fetch schema from Schema Registry: " + e.getMessage());
                throw new RuntimeException("Failed to fetch schema from Schema Registry. Ensure the subject name and registry URL are correct.", e);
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
                    .<GenericRecord>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                    .withTimestampAssigner((SerializableTimestampAssigner<GenericRecord>) (element, recordTimestamp) -> {
                        // Use the current system time as the event timestamp
                        return System.currentTimeMillis();
                    });


            // Add the source to the environment
            LOGGER.info("Adding Kafka source to the Flink execution environment...");
            DataStream<GenericRecord> stream = env.fromSource(source, watermarkStrategy, "Kafka Source");
            LOGGER.info("Kafka source added successfully.");

            stream.print();




            DataStream<GenericRecord> enrichedStream = stream.keyBy(value -> value.get("after_id"))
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
    public static Object processMySQLData(Object value, String key, Schema outputSchema) {
        if (value == null) {
            return null; // Handle null values
        }

        if (value instanceof Boolean) {
            // Convert Boolean to Integer (1 for true, 0 for false)
            return (boolean) value ? 1 : 0;
        } else if (value instanceof BigDecimal) {
            // Serialize BigDecimal to Avro format (or any other required format)
            return AvroBigDecimalUtil.serializeBigDecimal((BigDecimal) value, outputSchema, key);
        } else if (value instanceof Integer || value instanceof Long) {
            // Return Long or Integer as they are
            return value;
        } else if (value instanceof String) {
            // Return String as is
            return value;
        } else {
            // For unknown types, just return the value as it is
            return value;
        }
    }

    static {
        try {
            LOGGER.info("Loading output Avro schema from external file...");
            File outputSchemaFile = new File("/Users/rajatsinha/Desktop/mysql_kafka_stage/mysql_kafka_prod/src/main/resources/outputSchema.avsc");
            String outputSchemaString = new String(Files.readAllBytes(outputSchemaFile.toPath()), StandardCharsets.UTF_8);
            outputSchema = new Schema.Parser().parse(outputSchemaString);

            if (outputSchema == null) {
                throw new RuntimeException("Avro schema is null. Check if the schema is loaded properly.");
            }
            LOGGER.info("Output Avro schema loaded successfully.");
        } catch (Exception e) {
            throw new RuntimeException("Failed to load Avro schema", e);
        }
    }

    public static class BatchProcessor extends RichFlatMapFunction<GenericRecord, GenericRecord> {
        private transient ListState<GenericRecord> batchState;
        private final List<GenericRecord> batchBuffer = new ArrayList<>();
        private final List<Object> awbCodes = new ArrayList<>();
        private final List<Object> shipmentIds = new ArrayList<>();
        private final List<Object> orderIds = new ArrayList<>();
        private final List<Object> awbIds = new ArrayList<>();
        private long batchStartTime;

        @Override
        public void open(Configuration parameters) throws Exception {
            ListStateDescriptor<GenericRecord> descriptor = new ListStateDescriptor<>("batchState", TypeInformation.of(GenericRecord.class));
            batchState = getRuntimeContext().getListState(descriptor);
            batchStartTime = System.currentTimeMillis();
        }

        @Override
        public void flatMap(GenericRecord record, Collector<GenericRecord> out) throws Exception {
            batchBuffer.add(record);
            long currentTime = System.currentTimeMillis();

            if (batchBuffer.size() >= BATCH_SIZE_LIMIT || (currentTime - batchStartTime) >= TIMEOUT_LIMIT_MS) {
                List<GenericRecord> enrichedBatch = enrichBatch(batchBuffer);
                if (!enrichedBatch.isEmpty()) {
                    for (GenericRecord enrichedRecord : enrichedBatch) {
                        out.collect(enrichedRecord);
                    }
                }
                batchBuffer.clear();
                batchStartTime = currentTime;
            }
        }

        private List<GenericRecord> enrichBatch(List<GenericRecord> batch) {
            List<GenericRecord> enrichedBatch = new ArrayList<>();
            for (GenericRecord record : batch) {
                Map<String, Object> finalJson = new HashMap<>();
                record.getSchema().getFields().stream()
                    .filter(field -> field.name().startsWith("after_") && SHIPMENT_TOPIC_FIELDS.contains(field.name().substring("after_".length())))
                    .forEach(field -> {
                        String fieldNameWithoutPrefix = field.name().substring("after_".length());
                        Object fieldValue = record.get(field.name());

                        // Process field value types (e.g., Utf8, BigDecimal)
                        if (fieldValue instanceof Utf8) {
                            fieldValue = fieldValue.toString();
                        } else if (fieldValue instanceof BigDecimal) {
                            fieldValue = AvroBigDecimalUtil.serializeBigDecimal((BigDecimal) fieldValue, outputSchema, fieldNameWithoutPrefix);
                        }

                        finalJson.put(fieldNameWithoutPrefix, fieldValue);
                    });

                Long orderId = (Long) record.get("after_order_id");
                String awbCode = record.get("after_awb") != null ? record.get("after_awb").toString() : null;
                Long shipmentId = (Long) record.get("after_id");

                awbCodes.add(awbCode);
                orderIds.add(orderId);
                shipmentIds.add(shipmentId);



                Map<String, Object> awbDetails = MysqlQueryUtil.queryWithPrefix("awbs", List.of("awb_code", "shipment_id"), List.of(awbCodes, shipmentIds), "awb_", AWBS_TABLE_FIELDS);
                Map<String, Object> orderDetails = MysqlQueryUtil.queryWithPrefix("orders", List.of("id"), List.of(orderIds), "order_", ORDERS_TABLE_FIELDS);


                Long awbId = (Long) awbDetails.get("awb_id");
                awbIds.add(awbId);

                Map<String, Object> awbRatesDetails = MysqlQueryUtil.queryWithPrefix("awb_rates", List.of("awb_id", "awb_code"), List.of(awbIds, awbCodes), "awbRates_", AWB_RATES_TABLE_FIELDS);

                awbDetails.replaceAll((key, value) -> processMySQLData(value, key, outputSchema));
                orderDetails.replaceAll((key, value) -> processMySQLData(value, key, outputSchema));
                awbRatesDetails.replaceAll((key, value) -> processMySQLData(value, key, outputSchema));

                // Add AWB and Order details to finalJson
                finalJson.putAll(awbDetails);
                finalJson.putAll(orderDetails);
                finalJson.putAll(awbRatesDetails);

                long currentTimestamp = System.currentTimeMillis();
                String currentTimestampStr = Instant.ofEpochMilli(currentTimestamp).atZone(ZoneId.systemDefault()).toString();
                finalJson.put("created_at", finalJson.getOrDefault("created_at", currentTimestampStr));
                finalJson.put("updated_at", currentTimestampStr);
                finalJson.put("ts_ms", currentTimestamp);

                GenericRecord enrichedRecord = new GenericData.Record(outputSchema);
                finalJson.forEach(enrichedRecord::put);
                enrichedBatch.add(enrichedRecord);
            }
            return enrichedBatch;
        }
    }

}