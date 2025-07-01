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
    
    @Override
    public String toString() {
        return name;
    }
} 