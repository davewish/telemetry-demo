package org.mc.demo.telemetry.producer.config;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.mc.demo.common.dto.TelemetryEvent;

import org.apache.kafka.common.serialization.Serializer;

public class TelemetrySerializer implements Serializer<TelemetryEvent> {

  private final ObjectMapper objectMapper;

  public TelemetrySerializer() {
    objectMapper = new ObjectMapper();
    // Register module to handle Java 8 date/time types
    objectMapper.registerModule(new JavaTimeModule());
  }
  @Override
  public byte[] serialize(String topic, TelemetryEvent telemetryEvent) {
    try {
      return objectMapper.writeValueAsBytes(telemetryEvent);

    } catch (JsonProcessingException e) {
      throw new RuntimeException(e);
    } catch (Exception e) {
      throw new RuntimeException("Serialization failed", e);
    }
  }
}
