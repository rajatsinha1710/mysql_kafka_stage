package com.shiprocket.flink.constants;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import com.shiprocket.flink.stream.DataStream;

import org.apache.avro.Schema;
import org.apache.avro.SchemaBuilder;

import static com.shiprocket.flink.util.FileUtil.readFileFromResources;

import java.io.IOException;
import java.io.InputStream;

public class StaticData {

  private static final Logger LOGGER = LoggerFactory.getLogger(DataStream.class.getName());
  private static Schema outputSchema;

  public static Schema getOutputSchema() {
    try (InputStream inputStream = StaticData.class.getClassLoader().getResourceAsStream("shipmentsOutputSchema.avsc")) {
      if (inputStream == null) {
        LOGGER.error("Could not find shipmentsOutputSchema.avsc");
        return createDefaultOutputSchema();
      }
      return new Schema.Parser().parse(inputStream);
    } catch (IOException e) {
      LOGGER.error("Error reading shipmentsOutputSchema.avsc: {}", e.getMessage());
      return createDefaultOutputSchema();
    }
  }

  public static Schema getNDROutputSchema() {
    try (InputStream inputStream = StaticData.class.getClassLoader().getResourceAsStream("ndrOutputSchema.avsc")) {
      if (inputStream == null) {
        LOGGER.error("Could not find ndrOutputSchema.avsc");
        return createDefaultNDROutputSchema();
      }
      return new Schema.Parser().parse(inputStream);
    } catch (IOException e) {
      LOGGER.error("Error reading ndrOutputSchema.avsc: {}", e.getMessage());
      return createDefaultNDROutputSchema();
    }
  }

  private static Schema createDefaultOutputSchema() {
    return SchemaBuilder.record("ShipmentOutput")
      .fields()
      .requiredLong("id")
      .optionalString("status")
      .optionalString("awb")
      .optionalLong("order_id")
      .optionalString("courier")
      .optionalLong("sr_courier_id")
      .optionalString("op")
      .optionalLong("ts_ms_source_kafka")
      .optionalLong("ts_ms_merged_kafka")
      .endRecord();
  }

  private static Schema createDefaultNDROutputSchema() {
    return SchemaBuilder.record("NDROutput")
      .fields()
      .requiredLong("ndr_id")
      .optionalLong("shipment_id")
      .optionalString("status")
      .optionalString("awb_code")
      .optionalInt("attempts")
      .optionalString("first_ndr_raised")
      .optionalString("second_ndr_raised")
      .optionalString("third_ndr_raised")
      .optionalLong("ndr_raised_id_1")
      .optionalLong("ndr_raised_id_2")
      .optionalLong("ndr_raised_id_3")
      .optionalInt("count_first_ndr_raised")
      .optionalInt("count_second_ndr_raised")
      .optionalInt("count_third_ndr_raised")
      .optionalInt("first_action_by")
      .optionalInt("second_action_by")
      .optionalInt("third_action_by")
      .optionalString("first_seller_reattempt_request")
      .optionalString("latest_seller_reattempt_request")
      .optionalString("first_buyer_positive_request")
      .optionalString("second_buyer_positive_request")
      .optionalString("third_buyer_positive_request")
      .optionalString("first_bpr_source")
      .optionalString("second_bpr_source")
      .optionalString("third_bpr_source")
      .optionalString("shipments_status")
      .optionalString("awb_assign_date")
      .optionalLong("sr_courier_id")
      .optionalString("courier")
      .optionalInt("payment_method")
      .optionalString("mode")
      .optionalLong("company_id")
      .optionalString("shipped_date")
      .optionalString("zone")
      .optionalString("latest_shiprocket_reason")
      .optionalString("op")
      .optionalLong("ts_ms_source_kafka")
      .optionalLong("ts_ms_merged_kafka")
      .endRecord();
  }

}
