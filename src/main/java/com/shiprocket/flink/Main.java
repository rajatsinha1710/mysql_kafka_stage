package com.shiprocket.flink;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.shiprocket.flink.stream.DataStream;


public class Main {
  private static final Logger logger = LoggerFactory.getLogger(Main.class);

  public static void main(String[] args)
      throws Exception {
    logger.info("Starting the application...");

    // Call DataStreamLive to start your application
    DataStream.main(args);

    logger.info("Application has started.");
  }
}