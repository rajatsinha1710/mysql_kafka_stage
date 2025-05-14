package com.shiprocket.flink.constants;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.shiprocket.flink.stream.DataStream;

import org.apache.avro.Schema;

import static com.shiprocket.flink.util.FileUtil.readFileFromResources;


public class StaticData {

  private static final Logger LOGGER = LoggerFactory.getLogger(DataStream.class.getName());
  private static Schema outputSchema;

  public static Schema getOutputSchema()  {

    if(outputSchema == null) {
      try {
        String outputSchemaString = readFileFromResources("outputSchema_final.avsc");
        outputSchema = new Schema.Parser().parse(outputSchemaString);
      } catch (Exception e) {
        LOGGER.error("Failed to load output Avro schema", e);
        throw new RuntimeException("Failed to load Avro schema", e);
      }
    }

    return outputSchema;
  }

}
