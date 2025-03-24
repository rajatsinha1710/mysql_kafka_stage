package com.example;

import java.util.Arrays;
import java.util.List;

public class FieldConstants {

  // Shipment topic fields (Kafka)
  public static final List<String> SHIPMENT_TOPIC_FIELDS = Arrays.asList(
      "id", "order_id", "courier", "sr_courier_id", "created_at", "company_id", "status", "awb", "updated_at", "pickup_address_id", "channel_id", "awb_assign_date", "pickup_generated_date", "return_pickup_address_id", "rto_initiated_date", "rto_delivered_date", "etd"
  );

  // ORDER table fields (MySQL)
  public static final List<String> ORDERS_TABLE_FIELDS = Arrays.asList(
      "id", "total", "net_total", "customer_state", "customer_city", "customer_pincode", "created_at", "payment_method", "sla", "shipping_method"
  );

  // AWBS table fields (MySQL)
  public static final List<String> AWBS_TABLE_FIELDS = Arrays.asList(
      "id", "shipment_id", "applied_weight_amount", "charge_weight_amount", "awb_code"
  );

  // AWB Rates table fields (MySQL)
  public static final List<String> AWB_RATES_TABLE_FIELDS = Arrays.asList(
      "awb_id", "zone"
  );
}