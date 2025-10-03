package com.evoura.infra.sink;

import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import org.apache.flink.api.connector.sink2.Sink;
import org.apache.flink.api.connector.sink2.SinkWriter;

public class TestSink<IN> implements Sink<IN> {
  public static List<Object> sinkedValues = new ArrayList<>();

  @Override
  public SinkWriter<IN> createWriter(InitContext context) throws IOException {
    sinkedValues.clear();
    return new SinkWriter<>() {
      @Override
      public void write(IN element, Context context) {
        sinkedValues.add(element);
      }

      @Override
      public void flush(boolean endOfInput) {}

      @Override
      public void close() {}
    };
  }

  public static void clear() {
    sinkedValues.clear();
  }
}
