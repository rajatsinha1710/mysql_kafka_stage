package com.example;

import java.util.Arrays;
import java.util.List;

public class FieldConstants {

  // Shipment topic fields (Kafka)
  public static final List<String> SHIPMENT_TOPIC_FIELDS = Arrays.asList(
      "id",
      "order_id",
      "company_id",
      "channel_id",
      "invoice_no",
      "encrypt_invoice_name",
      "invoice_date",
      "courier",
      "sr_courier_id",
      "awb",
      "entry_tax",
      "awb_assign_date",
      "method",
      "channel_shipment_id",
      "weight",
      "dimensions",
      "volumetric_weight",
      "quantity",
      "cost",
      "tax",
      "cod_charges",
      "total",
      "seller_address",
      "pickup_address_id",
      "shipping_address",
      "customer_details",
      "isd_code",
      "status",
      "state_type",
      "sub_status",
      "status_code",
      "shipment_zone"
  );

  // ORDER table fields (MySQL)
  public static final List<String> ORDERS_TABLE_FIELDS = Arrays.asList(
      "company_id",
      "channel_id",
      "expedited",
      "shipping_method",
      "sla",
      "channel_order_id",
      "customer_name",
      "payment_method",
      "payment_status",
      "currency",
      "exchange_rate_usd",
      "exchange_rate_inr",
      "discount",
      "net_total",
      "total",
      "tax",
      "status",
      "status_code"
  );

  // AWBS table fields (MySQL)
  public static final List<String> AWBS_TABLE_FIELDS = Arrays.asList(
      "id",
      "courier_company_id",
      "awb_code",
      "cod",
      "order_id",
      // "shipment_id", // commented out if not used
      "awb_code_status",
      "applied_weight",
      "charged_weight",
      "billed_weight",
      "applied_weight_amount",
      "charge_weight_amount",
      "billed_weight_amount",
      "is_charge_deducted",
      "partially_billed",
      "company_id",
      "company_address_id",
      "freight_percentage",
      "flat_charges",
      "routing_code",
      "paid_status",
      "paid_against_balance",
      "return_awb_code",
      "manually_shipped",
      "manually_delivered",
      "status"
  );

  // AWB Rates table fields (MySQL)
  public static final List<String> AWB_RATES_TABLE_FIELDS = Arrays.asList(
      "awb_id",
      "uid",
      "is_domestic",
      "shipping_rate_per_half_kg",
      "shipping_rate_per_another_half_kg",
      "rto_rate_per_half_kg",
      "cod_charges",
      "declared_value",
      "entry_tax",
      "applicable_reverse_entry_tax",
      "cod_multiplier",
      "pickup_postcode",
      "delivery_postcode",
      "zone",
      "plan_id"
  );
}