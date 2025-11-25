package org.mc.demo.producer.service;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;


import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mc.demo.common.dto.TelemetryEvent;
import org.mc.demo.telemetry.producer.exception.ProducerServiceException;
import org.mc.demo.telemetry.producer.service.TelemetryProducerService;
import org.springframework.kafka.core.KafkaTemplate;

public class TelemetryProducerServiceTest {
  private KafkaTemplate<String , TelemetryEvent> kafkaTemplate;
  private TelemetryProducerService telemetryProducerService;
  @BeforeEach
 void setup(){
   kafkaTemplate=mock(KafkaTemplate.class);
   telemetryProducerService= new TelemetryProducerService(kafkaTemplate,"telemetry.raw");
 }
 @Test
 void testSendTelemetry_success(){
    telemetryProducerService.sendTelemetry();
    verify(kafkaTemplate, times(1)).send(anyString() ,anyString(),any(TelemetryEvent.class));
 }
 @Test
  void testSendTelemetry_exceptionWrapped(){
    doThrow(new RuntimeException("Failed to send telemetry")).when(kafkaTemplate).send(anyString(),anyString(),any(TelemetryEvent.class));
    assertThrows(ProducerServiceException.class, telemetryProducerService::sendTelemetry);
 }

}
