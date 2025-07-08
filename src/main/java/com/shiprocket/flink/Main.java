package com.shiprocket.flink;

import com.shiprocket.flink.config.Config;
import com.shiprocket.flink.pipeline.NDRPipeline;
import com.shiprocket.flink.pipeline.PipelineType;
import com.shiprocket.flink.pipeline.ShipmentsPipeline;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;

/**
 * Main application class for ShipRocket Flink Pipeline Framework
 * Uses application-prod.properties for configuration
 */
public class Main {
    private static final Logger LOGGER = LoggerFactory.getLogger(Main.class);

    public static void main(String[] args) throws Exception {
        LOGGER.info("Starting ShipRocket Flink Pipeline Framework");
        
        // Parse command line arguments
        String pipelineArg = parsePipelineArgument(args);
        
        // Setup Flink execution environment
        StreamExecutionEnvironment env = setupExecutionEnvironment();
        
        // Execute pipeline(s) based on argument
        executePipelines(pipelineArg, env, args);
        
        LOGGER.info("ShipRocket Flink Pipeline Framework completed");
    }

    /**
     * Parse pipeline argument from command line
     * @param args command line arguments
     * @return pipeline argument value
     */
    private static String parsePipelineArgument(String[] args) {
        if (args.length == 0) {
            return "all";
        }
        
        String pipelineArg = args[0].toLowerCase();
        LOGGER.info("Pipeline argument: {}", pipelineArg);
        return pipelineArg;
    }

    /**
     * Setup Flink execution environment with configuration
     * @return configured StreamExecutionEnvironment
     */
    private static StreamExecutionEnvironment setupExecutionEnvironment() {
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        
        // Set checkpoint interval
        long checkpointInterval = Config.getCheckpointIntervalMs();
        env.enableCheckpointing(checkpointInterval);
        
        // Set parallelism
        int parallelism = Config.getParallelism();
        env.setParallelism(parallelism);
        
        LOGGER.info("Flink execution environment configured - Checkpoint Interval: {}ms, Parallelism: {}", 
                   checkpointInterval, parallelism);
        
        return env;
    }

    /**
     * Execute pipeline(s) based on the pipeline argument
     * @param pipelineArg pipeline argument from command line
     * @param env Flink execution environment
     * @param args command line arguments
     * @throws Exception if pipeline execution fails
     */
    private static void executePipelines(String pipelineArg, StreamExecutionEnvironment env, String[] args) throws Exception {
        switch (pipelineArg) {
            case "all":
                LOGGER.info("Executing all pipelines");
                executeAllPipelines(env, args);
                break;
                
            case "ndr":
                LOGGER.info("Executing NDR pipeline");
                executePipeline(PipelineType.NDR, env, args);
                break;
                
            case "shipments":
                LOGGER.info("Executing Shipments pipeline");
                executePipeline(PipelineType.SHIPMENTS, env, args);
                break;
                
            case "help":
                printUsage();
                break;
                
            default:
                LOGGER.error("Unknown pipeline: {}. Use 'help' for usage information.", pipelineArg);
                printUsage();
                System.exit(1);
                break;
        }
    }

    /**
     * Execute all pipelines
     * @param env Flink execution environment
     * @param args command line arguments
     * @throws Exception if pipeline execution fails
     */
    private static void executeAllPipelines(StreamExecutionEnvironment env, String[] args) throws Exception {
        List<PipelineType> allPipelines = Arrays.asList(PipelineType.NDR, PipelineType.SHIPMENTS);
        executePipelines(allPipelines, env, args);
    }

    /**
     * Print usage information
     */
    private static void printUsage() {
        System.out.println("ShipRocket Flink Pipeline Framework");
        System.out.println("==================================");
        System.out.println();
        System.out.println("Usage: java -jar <jar-file> [pipeline]");
        System.out.println();
        System.out.println("Pipelines:");
        System.out.println("  all        - Execute all pipelines (NDR and Shipments)");
        System.out.println("  ndr        - Execute NDR pipeline");
        System.out.println("  shipments  - Execute Shipments pipeline");
        System.out.println();
        System.out.println("Commands:");
        System.out.println("  help       - Show this usage information");
        System.out.println();
        System.out.println("Examples:");
        System.out.println("  java -jar flink-pipeline.jar all");
        System.out.println("  java -jar flink-pipeline.jar ndr");
        System.out.println("  java -jar flink-pipeline.jar shipments");
        System.out.println();
        System.out.println("Configuration:");
        System.out.println("  Configuration is loaded from application-prod.properties");
        System.out.println("  Environment variables can be used to override configuration values");
    }

    /**
     * Execute pipeline using PipelineType enum
     * @param pipelineType pipeline type to execute
     * @param env Flink execution environment
     * @param args command line arguments
     * @throws Exception if pipeline execution fails
     */
    public static void executePipeline(PipelineType pipelineType, StreamExecutionEnvironment env, String[] args) throws Exception {
        LOGGER.info("Starting {} pipeline execution", pipelineType.getDescription());
        
        switch (pipelineType) {
            case NDR:
                NDRPipeline ndrPipeline = new NDRPipeline();
                ndrPipeline.execute(env, args);
                break;
                
            case SHIPMENTS:
                ShipmentsPipeline shipmentsPipeline = new ShipmentsPipeline();
                shipmentsPipeline.execute(env, args);
                break;
                
            default:
                throw new IllegalArgumentException("Unsupported pipeline type: " + pipelineType);
        }
        
        LOGGER.info("{} pipeline execution completed", pipelineType.getDescription());
    }

    /**
     * Execute pipeline using PipelineType enum with empty args
     * @param pipelineType pipeline type to execute
     * @param env Flink execution environment
     * @throws Exception if pipeline execution fails
     */
    public static void executePipeline(PipelineType pipelineType, StreamExecutionEnvironment env) throws Exception {
        executePipeline(pipelineType, env, new String[0]);
    }

    /**
     * Execute multiple pipelines using PipelineType enum
     * @param pipelineTypes list of pipeline types to execute
     * @param env Flink execution environment
     * @param args command line arguments
     * @throws Exception if pipeline execution fails
     */
    public static void executePipelines(List<PipelineType> pipelineTypes, StreamExecutionEnvironment env, String[] args) throws Exception {
        LOGGER.info("Starting execution of {} pipelines: {}", 
                   pipelineTypes.size(), 
                   Arrays.toString(pipelineTypes.toArray()));
        
        for (PipelineType pipelineType : pipelineTypes) {
            try {
                executePipeline(pipelineType, env, args);
            } catch (Exception e) {
                LOGGER.error("Failed to execute {} pipeline", pipelineType.getDescription(), e);
                throw e;
            }
        }
        
        LOGGER.info("All pipelines execution completed");
    }

    /**
     * Execute multiple pipelines using PipelineType enum with empty args
     * @param pipelineTypes list of pipeline types to execute
     * @param env Flink execution environment
     * @throws Exception if pipeline execution fails
     */
    public static void executePipelines(List<PipelineType> pipelineTypes, StreamExecutionEnvironment env) throws Exception {
        executePipelines(pipelineTypes, env, new String[0]);
    }
}