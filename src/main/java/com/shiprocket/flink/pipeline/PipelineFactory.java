package com.shiprocket.flink.pipeline;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Factory class to create different pipeline instances
 */
public class PipelineFactory {
    
    private static final Logger LOGGER = LoggerFactory.getLogger(PipelineFactory.class);
    
    public enum PipelineType {
        SHIPMENTS("shipments"),
        NDR("ndr");
        
        private final String value;
        
        PipelineType(String value) {
            this.value = value;
        }
        
        public String getValue() {
            return value;
        }
        
        public static PipelineType fromString(String text) {
            for (PipelineType type : PipelineType.values()) {
                if (type.value.equalsIgnoreCase(text)) {
                    return type;
                }
            }
            throw new IllegalArgumentException("Unknown pipeline type: " + text);
        }
    }
    
    /**
     * Create a pipeline instance based on the pipeline type
     * @param pipelineType The type of pipeline to create
     * @return BasePipeline instance
     */
    public static BasePipeline createPipeline(PipelineType pipelineType) {
        LOGGER.info("Creating pipeline of type: {}", pipelineType.getValue());
        
        switch (pipelineType) {
            case SHIPMENTS:
                return new ShipmentsPipeline();
            case NDR:
                return new NDRPipeline();
            default:
                throw new IllegalArgumentException("Unsupported pipeline type: " + pipelineType);
        }
    }
    
    /**
     * Create a pipeline instance based on the pipeline type string
     * @param pipelineTypeStr The pipeline type as string
     * @return BasePipeline instance
     */
    public static BasePipeline createPipeline(String pipelineTypeStr) {
        PipelineType pipelineType = PipelineType.fromString(pipelineTypeStr);
        return createPipeline(pipelineType);
    }
} 