package com.example;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericRecord;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class AsyncBatchEnrichmentProcessFunction extends ProcessFunction<GenericRecord, GenericRecord> {
  private static final int BATCH_SIZE = 500;
  private static final long TIMEOUT_MS = 2000;

  private transient ListState<GenericRecord> batchState;
  private transient ValueState<Long> firstArrivalTime;
  private transient ExecutorService enrichmentExecutor;

  private final Schema outputSchema;

  public AsyncBatchEnrichmentProcessFunction(Schema outputSchema) {
    this.outputSchema = outputSchema;
  }

  @Override
  public void open(Configuration parameters) {
    enrichmentExecutor = Executors.newFixedThreadPool(10);

    ListStateDescriptor<GenericRecord> listDesc =
        new ListStateDescriptor<>("batch-buffer", TypeInformation.of(GenericRecord.class));
    batchState = getRuntimeContext().getListState(listDesc);

    ValueStateDescriptor<Long> timeDesc = new ValueStateDescriptor<>("first-arrival", Long.class);
    firstArrivalTime = getRuntimeContext().getState(timeDesc);
  }

  @Override
  public void processElement(GenericRecord value, Context ctx, Collector<GenericRecord> out) throws Exception {
    List<GenericRecord> buffer = new ArrayList<>();
    batchState.get().forEach(buffer::add);
    buffer.add(value);
    batchState.update(buffer);

    if (firstArrivalTime.value() == null) {
      long ts = ctx.timerService().currentProcessingTime();
      ctx.timerService().registerProcessingTimeTimer(ts + TIMEOUT_MS);
      firstArrivalTime.update(ts);
    }

    if (buffer.size() >= BATCH_SIZE) {
      flushAsync(buffer, out);
      batchState.clear();
      firstArrivalTime.clear();
    }
  }

  @Override
  public void onTimer(long timestamp, OnTimerContext ctx, Collector<GenericRecord> out) throws Exception {
    List<GenericRecord> buffer = new ArrayList<>();
    batchState.get().forEach(buffer::add);

    if (!buffer.isEmpty()) {
      flushAsync(buffer, out);
      batchState.clear();
      firstArrivalTime.clear();
    }
  }

  private void flushAsync(List<GenericRecord> batch, Collector<GenericRecord> out) {
    enrichmentExecutor.submit(() -> {
      try {
        List<GenericRecord> enriched = BatchEnrichmentUtil.enrichBatch(batch, outputSchema);
        synchronized (out) {
          for (GenericRecord r : enriched) {
            out.collect(r);
          }
        }
      } catch (Exception e) {
        e.printStackTrace();
      }
    });
  }

  @Override
  public void close() throws Exception {
    enrichmentExecutor.shutdownNow();
  }
}
