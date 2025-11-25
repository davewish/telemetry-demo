package org.mc.demo.telemetry.producer.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.time.Instant;
import java.util.Random;
import java.util.UUID;

import org.mc.demo.common.dto.TelemetryEvent;
import org.mc.demo.telemetry.producer.exception.ProducerServiceException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

@Service
public class TelemetryProducerService {

  private final Logger log= LoggerFactory.getLogger(TelemetryProducerService.class);
  private final KafkaTemplate<String, TelemetryEvent> kafkaTemplate;
  private final String topic;
  private final Random random = new Random();
  private final ObjectMapper objectMapper = new ObjectMapper();
  public TelemetryProducerService(KafkaTemplate<String,TelemetryEvent> kafkaTemplate,
      @Value("${telemetry.topic:telemetry.raw}") String topic) {
    this.kafkaTemplate = kafkaTemplate;
    this.topic = topic;
  }
  @Scheduled(fixedDelayString = "${telemetry.producer.rate:5000}")
  public  void sendTelemetry(){
    try{
      TelemetryEvent event= generateTelemetry();

      kafkaTemplate.send("sent telemetry" ,event.deviceId(), event);

      log.info("Telemetry | deviceId={} |  speed={} | timestamp={}",event.deviceId(),event.speed(),event.timestamp());
    }catch (Exception e){
      log.error("Error sending telemetry to topic {}", topic,e);
      throw  new ProducerServiceException("Failed to send telemetry",e);
    }

  }
  public TelemetryEvent generateTelemetry(){
    return new TelemetryEvent(
        "device-" + UUID.randomUUID().toString().substring(0, 8),
        Instant.now(),
        51.5 + random.nextDouble() * 0.1 - 0.05,
        0.12 + random.nextDouble() * 0.1 - 0.05,
        random.nextDouble() * 120
    );
  }
}
