package com.shiprocket.flink.pipeline;

import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Arrays;
import java.util.List;

/**
 * Pipeline manager for executing different types of pipelines
 * Uses application-prod.properties for configuration
 */
public class PipelineManager {
    private static final Logger LOGGER = LoggerFactory.getLogger(PipelineManager.class);

    /**
     * Execute a specific pipeline using PipelineType enum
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
     * Execute a specific pipeline using PipelineType enum with empty args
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

    /**
     * Execute all pipelines
     * @param env Flink execution environment
     * @param args command line arguments
     * @throws Exception if pipeline execution fails
     */
    public static void executeAllPipelines(StreamExecutionEnvironment env, String[] args) throws Exception {
        List<PipelineType> allPipelines = Arrays.asList(PipelineType.NDR, PipelineType.SHIPMENTS);
        executePipelines(allPipelines, env, args);
    }

    /**
     * Execute all pipelines with empty args
     * @param env Flink execution environment
     * @throws Exception if pipeline execution fails
     */
    public static void executeAllPipelines(StreamExecutionEnvironment env) throws Exception {
        executeAllPipelines(env, new String[0]);
    }
} 