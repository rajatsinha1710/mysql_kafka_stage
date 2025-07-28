package com.shiprocket.flink.util;

import java.io.IOException;
import java.io.InputStream;

import com.shiprocket.flink.processor.ShipmentsBatchProcessor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class FileUtil {
    private static final Logger LOGGER = LoggerFactory.getLogger(FileUtil.class);

    public static String readFileFromResources(String fileName) {
        InputStream inputStream = ShipmentsBatchProcessor.class.getClassLoader().getResourceAsStream(fileName);
        if (inputStream == null) {
            LOGGER.error("Could not find file: {}", fileName);
            return null;
        }
        try {
            return new String(inputStream.readAllBytes());
        } catch (IOException e) {
            LOGGER.error("Error reading file: {}", fileName, e);
            return null;
        }
    }
}
