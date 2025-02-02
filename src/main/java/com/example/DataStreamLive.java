package com.example;

import com.google.gson.Gson;
import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import de.javakaffee.kryoserializers.UnmodifiableCollectionsSerializer;
import io.confluent.kafka.schemaregistry.client.CachedSchemaRegistryClient;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.util.Utf8;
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
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.time.Instant;
import java.time.ZoneId;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.logging.Logger;
import java.util.stream.Collectors;
import com.example.AvroBigDecimalUtil;

public class DataStreamLive {

    private static final Logger LOGGER = Logger.getLogger(DataStreamLive.class.getName());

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
//            "entry_tax",
            "awb_assign_date",
            "method",
            "channel_shipment_id",
            "weight",
            "dimensions",
            "volumetric_weight",
            "quantity",
//            "cost",
//            "tax",
//            "cod_charges",
//            "total",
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
//            "shipment_id",
//            "device_id",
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
            properties.load(Files.newInputStream(Paths.get("/Users/rajatsinha/Desktop/mysql_kafka_stage/mysql_kafka_stage/src/main/resources/consumer.properties")));
            LOGGER.info("Properties loaded successfully.");

            properties.put("sasl.mechanism", "SCRAM-SHA-512");
            properties.put("security.protocol", "SASL_PLAINTEXT");
            properties.put("sasl.jaas.config",
                    "org.apache.kafka.common.security.scram.ScramLoginModule required " +
                            "username=\"rajatuser\" " +
                            "password=\"S4M1DFMjKVjHDc1KeK7SQDWESwfeDl6v\";");

            String bootstrapServers = properties.getProperty("bootstrap.servers");
            String schemaRegistryUrl = properties.getProperty("schema.registry.url");
            String inputTopic = "shipments";
            String outputTopic = "merged_stream_Test";
            String groupId = properties.getProperty("group.id");


            String saslMechanism = properties.getProperty("sasl.mechanism");
            String securityProtocol = properties.getProperty("security.protocol");

            LOGGER.info("SASL Mechanism: " + saslMechanism);
            LOGGER.info("Security Protocol: " + securityProtocol);

            // Do not log the password, just the other properties
            LOGGER.info("SASL properties loaded (password excluded for security): Mechanism=" + saslMechanism + ", Protocol=" + securityProtocol);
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
                    .setStartingOffsets(OffsetsInitializer.earliest())
                    .setProperties(properties)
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

            stream.print();


            // Load the output Avro schema from the external file
            LOGGER.info("Loading output Avro schema from external file...");
            File outputSchemaFile = new File("/Users/rajatsinha/Desktop/mysql_kafka_stage/mysql_kafka_stage/src/main/resources/outputSchema.avsc");
            String outputSchemaString = new String(Files.readAllBytes(outputSchemaFile.toPath()), StandardCharsets.UTF_8);
            Schema outputSchema = new Schema.Parser().parse(outputSchemaString);


            if (outputSchema == null) {
                throw new RuntimeException("Avro schema is null. Check if the schema is loaded properly.");
            }
            LOGGER.info("Output Avro schema loaded successfully.");
            // Process the Kafka stream
            DataStream<GenericRecord> enrichedStream = stream.map(record -> {
                // Initialize the enriched record with the output schema
                GenericRecord enrichedRecord = new GenericData.Record(outputSchema);

                // Define the finalJson map to store enriched data
                Map<String, Object> finalJson = new HashMap<>();

                // Extract and map Kafka fields, removing the "after_" prefix
                record.getSchema().getFields().stream()
                        .filter(field -> field.name().startsWith("after_") && SHIPMENT_TOPIC_FIELDS.contains(field.name().substring("after_".length()))) // Filter fields with "after_" prefix
                        .forEach(field -> {
                            // Remove "after_" prefix from field name
                            String fieldNameWithoutPrefix = field.name().substring("after_".length());
                            Object fieldValue = record.get(field.name());

                            // Handle field value types (ByteBuffer, Utf8, etc.)
                            if (fieldValue instanceof ByteBuffer) {
                                // Convert ByteBuffer to String
                                fieldValue = new String(((ByteBuffer) fieldValue).array(), StandardCharsets.UTF_8).trim();
                            } else if (fieldValue instanceof Utf8) {
                                // Convert Utf8 to String
                                fieldValue = fieldValue.toString();
                            }

                            // Add the field to the finalJson with the clean field name
                            finalJson.put(fieldNameWithoutPrefix, fieldValue);
//                            System.out.println("Shipment Details: " + finalJson);

                        });

                // Extract specific fields for queries
                Long orderId = record.get("after_order_id") != null ? (Long) record.get("after_order_id") : null;
                String awbCode = record.get("after_awb") != null ? record.get("after_awb").toString() : null;

                // Query MySQL for AWB details and apply transformations
                Map<String, Object> awbDetails = queryMySQLWithPrefix("awbs", "awb_code", awbCode, "awb_", AWBS_TABLE_FIELDS);
                awbDetails.replaceAll((key, value) -> {
                    if (value instanceof Boolean) {
                        return (boolean) value ? 1 : 0; // Convert Boolean to Integer
                    } else if (value instanceof BigDecimal) {
                        return AvroBigDecimalUtil.serializeBigDecimal((BigDecimal) value, outputSchema, key); // Serialize BigDecimal to Avro format
                    }
                    return value;
                });

                // Query MySQL for Order details and apply transformations
                Map<String, Object> orderDetails = queryMySQLWithPrefix("orders", "id", orderId, "order_", ORDERS_TABLE_FIELDS);
                orderDetails.replaceAll((key, value) -> {
                    if (value instanceof Boolean) {
                        return (boolean) value ? 1 : 0;
                    } else if (value instanceof BigDecimal) {
                        return AvroBigDecimalUtil.serializeBigDecimal((BigDecimal) value, outputSchema, key);
                    }
                    return value;
                });

                // Add AWB and Order details to finalJson
                finalJson.putAll(awbDetails);
                finalJson.putAll(orderDetails);


                System.out.println("AWB Details: " + awbDetails);
                System.out.println("Order Details: " + orderDetails);

                // Get the current timestamp in milliseconds
                long currentTimestamp = System.currentTimeMillis();
                String currentTimestampStr = Instant.ofEpochMilli(currentTimestamp)
                        .atZone(ZoneId.systemDefault())
                        .toString(); // Convert to ISO-8601 format

                // Add the timestamp fields
                finalJson.put("created_at", finalJson.getOrDefault("created_at", currentTimestampStr)); // Preserve existing created_at or use current time
                finalJson.put("updated_at", currentTimestampStr); // Always update updated_at to the current time
                finalJson.put("ts_ms", currentTimestamp); // Store timestamp as long

                // Convert the enriched JSON map into a string
                String finalJsonStr = new Gson().toJson(finalJson);

                System.out.println("Final JSON: " + new Gson().toJson(finalJson));

//                // Deserialize the JSON back into a GenericRecord
//                DatumReader<GenericRecord> datumReader = new GenericDatumReader<>(outputSchema);
//                Decoder decoder = DecoderFactory.get().jsonDecoder(outputSchema, finalJsonStr);
//                GenericRecord genericRecord = datumReader.read(null, decoder);
//
//                return genericRecord;

                // Populate enrichedRecord with values from finalJson
                finalJson.forEach((key, value) -> {
                    enrichedRecord.put(key, value);
                });

// Return the populated enrichedRecord
                return enrichedRecord;
            }).returns(new GenericRecordAvroTypeInfo(outputSchema));

            KafkaSink<GenericRecord> kafkaSink = KafkaSink.<GenericRecord>builder()
                    .setBootstrapServers(bootstrapServers)
                    .setRecordSerializer(
                            KafkaRecordSerializationSchema.builder()
                                    .setTopic(outputTopic)
                                    .setValueSerializationSchema(
                                            ConfluentRegistryAvroSerializationSchema.forGeneric(
                                                    outputTopic, outputSchema, schemaRegistryUrl
                                            )
                                    )
                                    .build()
                    )
                    .setDeliveryGuarantee(DeliveryGuarantee.AT_LEAST_ONCE)
                    .setKafkaProducerConfig(properties)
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


    private static HikariDataSource dataSource;

    static {
        HikariConfig config = new HikariConfig();
        config.setJdbcUrl("jdbc:mysql://localhost:3380/sr_serviceability_multichannel_qa_1");
        config.setUsername("confluent");
        config.setPassword("YvHqAAaUV5ZAMYD");
        config.setMaximumPoolSize(10); // Adjust based on your expected load
        dataSource = new HikariDataSource(config);

        // Register a shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Application shutting down. Cleaning up resources...");
            if (dataSource != null) {
                if (!dataSource.isClosed()) {
                    dataSource.close();
                    System.out.println("HikariCP connection pool closed.");
                } else {
                    System.out.println("HikariCP connection pool was already closed.");
                }
            } else {
                System.out.println("DataSource is null; nothing to close.");
            }

            // Verify connection status after closure
            try {
                if (dataSource != null && !dataSource.isClosed()) {
                    System.out.println("Connection pool is still open! Cleanup failed.");
                } else {
                    System.out.println("Connection pool successfully closed.");
                }
            } catch (Exception e) {
                System.err.println("Error checking connection pool status: " + e.getMessage());
            }
        }));
    }

    private static Map<String, Object> queryMySQLWithPrefix(String tableName, String columnName, Object value, String prefix, List<String> selectedFields) {
        String fieldsClause = selectedFields.stream()
                .map(field -> "`" + field + "`") // Add backticks
                .collect(Collectors.joining(", "));

        String query = "SELECT " + fieldsClause + "FROM " + tableName + " WHERE " + columnName + " = ?";

        Map<String, Object> result = new HashMap<>();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement preparedStatement = connection.prepareStatement(query)) {

            preparedStatement.setObject(1, value);
            ResultSet resultSet = preparedStatement.executeQuery();

            if (resultSet.next()) {
                int columnCount = resultSet.getMetaData().getColumnCount();
                for (int i = 1; i <= columnCount; i++) {
                    String columnNameResult = resultSet.getMetaData().getColumnName(i);
                    Object columnValue = resultSet.getObject(i);
                    result.put(prefix + columnNameResult, columnValue);
                }
            }
        } catch (Exception e) {
            LOGGER.severe("Error querying MySQL: " + e.getMessage());
            result.put(prefix + "error", e.getMessage());
        }
        return result;
    }
}