package org.mc.demo.telemetry.producer.config;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.apache.kafka.common.serialization.Deserializer;
import org.mc.demo.common.dto.TelemetryEvent;

import java.util.Map;

public class TelemetryDeserializer implements Deserializer<TelemetryEvent> {

  private final ObjectMapper objectMapper ;

  @Override
  public void configure(Map<String, ?> configs, boolean isKey) {
    // No configuration needed
  }
  public TelemetryDeserializer() {
    objectMapper = new ObjectMapper();
    // Register module to handle Java 8 date/time types
    objectMapper.registerModule(new JavaTimeModule());
  }


  @Override
  public TelemetryEvent deserialize(String topic, byte[] data) {
    if (data == null || data.length == 0) {
      return null;
    }
    try {
      return objectMapper.readValue(data, TelemetryEvent.class);
    } catch (Exception e) {
      throw new RuntimeException("Failed to deserialize TelemetryEvent", e);
    }
  }

  @Override
  public void close() {
    // No resources to close
  }
}

