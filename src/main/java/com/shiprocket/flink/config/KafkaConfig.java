package com.shiprocket.flink.config;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;
import javax.annotation.Nullable;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class KafkaConfig {
    private static final Logger LOGGER = LoggerFactory.getLogger(KafkaConfig.class);
    private static Properties properties;

    public static Properties getProperties() throws IOException {
        if (properties == null) {
            properties = loadProperties();
        }
        return properties;
    }

    private static @Nullable Properties loadProperties() throws IOException {
        Properties props = new Properties();
        try (InputStream input = KafkaConfig.class.getClassLoader().getResourceAsStream("consumer.properties")) {
            if (input == null) {
                throw new IllegalStateException("consumer.properties not found");
            }
            props.load(input);
            LOGGER.info("Kafka properties loaded successfully");
            return props;
        }
    }
}
