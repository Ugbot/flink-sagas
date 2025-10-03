package com.evoura.ververica.saga.function;

import com.evoura.ververica.saga.serde.OrderEvent;
import org.apache.flink.api.common.eventtime.Watermark;
import org.apache.flink.api.common.eventtime.WatermarkGenerator;
import org.apache.flink.api.common.eventtime.WatermarkOutput;

public class PeriodicWatermarkGenerator implements WatermarkGenerator<OrderEvent> {
  @Override
  public void onEvent(OrderEvent event, long eventTimestamp, WatermarkOutput output) {
    // Optionally, you can emit a watermark based on the event timestamp
    output.emitWatermark(new Watermark(event.timestamp));
  }

  @Override
  public void onPeriodicEmit(WatermarkOutput output) {
    // Emit watermark based on processing time
    long currentProcessingTime = System.currentTimeMillis();
    output.emitWatermark(new Watermark(currentProcessingTime));
  }
}
