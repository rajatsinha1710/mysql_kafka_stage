package com.shiprocket.flink.constants;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

public class NDRStatusMapping {
    private static final Map<String, String> STATUS_MAP;
    static {
        Map<String, String> map = new HashMap<>();
        map.put("SRNDR1", "Consignee Uncontactable");
        map.put("SRNDR10", "Entry Restricted Area");
        map.put("SRNDR11", "Out of Delivery Area");
        map.put("SRNDR12", "Payment/Qty/Bill/OTP Dispute");
        map.put("SRNDR13", "Reattempt Next Day");
        map.put("SRNDR14", "Customer Requested Open Delivery");
        map.put("SRNDR15", "Customer did not show ID card");
        map.put("SRNDR16", "Customer Not Available");
        map.put("SRNDR17", "COVID - Access Restricted");
        map.put("SRNDR18", "Customer Refused - OTP Verified");
        map.put("SRNDR19", "Customer Refused - IVR Verified");
        map.put("SRNDR2", "Wrong Address");
        map.put("SRNDR20", "Delivery not attempted");
        map.put("SRNDR21", "Customer Not Ready with Exchange Item");
        map.put("SRNDR22", "Doubtful order");
        map.put("SRNDR3", "COD Not Ready");
        map.put("SRNDR4", "Customer Asked For Future Delivery");
        map.put("SRNDR5", "Customer Asked For Self Collect");
        map.put("SRNDR6", "Customer Refused");
        map.put("SRNDR7", "Auto Reattempt");
        map.put("SRNDR8", "Office/Residence Closed");
        map.put("SRNDR9", "Others");
        STATUS_MAP = Collections.unmodifiableMap(map);
    }

    public static String getStatusDescription(String statusId) {
        return STATUS_MAP.getOrDefault(statusId, statusId);
    }
} 