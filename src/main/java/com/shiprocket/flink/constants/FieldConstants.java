package com.shiprocket.flink.constants;

import java.util.Arrays;
import java.util.List;


public class FieldConstants {

  // Shipment topic fields (Kafka)
  public static final List<String> SHIPMENT_TOPIC_FIELDS = Arrays.asList(
      "id", "order_id", "courier", "sr_courier_id", "created_at", "company_id", "status", "awb", "updated_at", "awb_assign_date", "rto_initiated_date", "rto_delivered_date", "etd", "pickup_scheduled_date", "shipped_date", "delivered_date","total"
  );

  // ORDER table fields (MySQL)
  public static final List<String> ORDERS_TABLE_FIELDS = Arrays.asList(
      "id", "total", "net_total", "customer_state", "customer_city", "customer_pincode", "created_at", "payment_method", "sla", "shipping_method", "channel_id", "company_id"
  );

  // AWBS table fields (MySQL)
  public static final List<String> AWBS_TABLE_FIELDS = Arrays.asList(
      "id", "shipment_id", "applied_weight_amount", "charge_weight_amount", "awb_code", "cod"
  );

  // AWB Rates table fields (MySQL)
  public static final List<String> AWB_RATES_TABLE_FIELDS = Arrays.asList(
      "awb_id", "zone"
  );

  public static final List<String> AWB_METADATA_TABLE_FIELDS = Arrays.asList(
      "ofd1", "picked_up_date", "awb_code"
  );

  public static final List<String> CHANNELS_TABLE_FIELDS =  Arrays.asList(
    "id", "name", "base_channel_code", "company_id"
  );

  public static final List<String> BASE_CHANNELS_TABLE_FIELDS = Arrays.asList(
    "code", "name"
  );

  public static final List<String> COURIERS_TABLE_FIELDS = Arrays.asList(
      "id", "mode"
  );

}