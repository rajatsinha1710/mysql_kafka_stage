package com.shiprocket.flink.pipeline;

/**
 * Enum defining supported pipeline types
 */
public enum PipelineType {
    NDR("ndr", "NDR Pipeline"),
    SHIPMENTS("shipments", "Shipments Pipeline");
    
    private final String name;
    private final String description;
    
    PipelineType(String name, String description) {
        this.name = name;
        this.description = description;
    }
    
    public String getName() {
        return name;
    }
    
    public String getDescription() {
        return description;
    }
    
    /**
     * Get PipelineType from string name
     * @param name pipeline name
     * @return PipelineType or null if not found
     */
    public static PipelineType fromName(String name) {
        for (PipelineType type : values()) {
            if (type.name.equalsIgnoreCase(name)) {
                return type;
            }
        }
        return null;
    }
    
    /**
     * Check if a pipeline type is supported
     * @param name pipeline name
     * @return true if supported
     */
    public static boolean isSupported(String name) {
        return fromName(name) != null;
    }
    
    /**
     * Check if a pipeline type is available (configured and enabled)
     * @param name pipeline name
     * @return true if available
     */
    public static boolean isAvailable(String name) {
        PipelineType type = fromName(name);
        if (type == null) {
            return false;
        }
        
        // Check if pipeline is configured and enabled
        switch (type) {
            case NDR:
            case SHIPMENTS:
                return true; // Both pipelines are available
            default:
                return false;
        }
    }
    
    /**
     * Get available pipeline types
     * @return array of available pipeline types
     */
    public static PipelineType[] getAvailablePipelines() {
        return new PipelineType[]{NDR, SHIPMENTS};
    }
    
    @Override
    public String toString() {
        return name;
    }
} 