package com.shiprocket.flink.test;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.io.InputStream;
import java.util.Properties;

/**
 * Test Configuration Loader
 * Loads application-test.properties for testing purposes
 */
public class TestConfigLoader {
    private static final Logger LOGGER = LoggerFactory.getLogger(TestConfigLoader.class);
    private static final Properties testProperties = loadTestProperties();

    private static Properties loadTestProperties() {
        Properties props = new Properties();
        try (InputStream input = TestConfigLoader.class.getClassLoader().getResourceAsStream("application-test.properties")) {
            if (input == null) {
                LOGGER.warn("application-test.properties not found, falling back to application.properties");
                // Fallback to application.properties if test properties not found
                try (InputStream fallbackInput = TestConfigLoader.class.getClassLoader().getResourceAsStream("application.properties")) {
                    if (fallbackInput != null) {
                        props.load(fallbackInput);
                        LOGGER.info("Loaded fallback application.properties for testing");
                    } else {
                        throw new RuntimeException("Neither application-test.properties nor application.properties found");
                    }
                }
            } else {
                props.load(input);
                LOGGER.info("Loaded application-test.properties for testing");
            }
        } catch (IOException e) {
            throw new RuntimeException("Failed to load test configuration properties", e);
        }
        return props;
    }

    /**
     * Get test property value
     * @param key property key
     * @return property value
     */
    public static String getProperty(String key) {
        return testProperties.getProperty(key);
    }

    /**
     * Get test property value with default
     * @param key property key
     * @param defaultValue default value if property not found
     * @return property value or default
     */
    public static String getProperty(String key, String defaultValue) {
        return testProperties.getProperty(key, defaultValue);
    }

    /**
     * Get test property as integer
     * @param key property key
     * @param defaultValue default value if property not found
     * @return property value as integer
     */
    public static int getPropertyAsInt(String key, int defaultValue) {
        String value = testProperties.getProperty(key);
        if (value == null) {
            return defaultValue;
        }
        try {
            return Integer.parseInt(value);
        } catch (NumberFormatException e) {
            LOGGER.warn("Invalid integer value for property {}: {}, using default: {}", key, value, defaultValue);
            return defaultValue;
        }
    }

    /**
     * Get test property as long
     * @param key property key
     * @param defaultValue default value if property not found
     * @return property value as long
     */
    public static long getPropertyAsLong(String key, long defaultValue) {
        String value = testProperties.getProperty(key);
        if (value == null) {
            return defaultValue;
        }
        try {
            return Long.parseLong(value);
        } catch (NumberFormatException e) {
            LOGGER.warn("Invalid long value for property {}: {}, using default: {}", key, value, defaultValue);
            return defaultValue;
        }
    }

    /**
     * Check if test property exists
     * @param key property key
     * @return true if property exists
     */
    public static boolean hasProperty(String key) {
        return testProperties.containsKey(key);
    }

    /**
     * Get all test properties
     * @return Properties object
     */
    public static Properties getAllProperties() {
        return new Properties(testProperties);
    }
} 