package org.mc.demo.producer.service;



import static org.assertj.core.api.AssertionsForClassTypes.assertThat;

import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.mc.demo.common.dto.TelemetryEvent;
import org.mc.demo.telemetry.producer.ProducerApplication;
import org.mc.demo.telemetry.producer.config.TelemetryDeserializer;
import org.mc.demo.telemetry.producer.service.TelemetryProducerService;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.DynamicPropertyRegistrar;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.junit.jupiter.Testcontainers;

import org.testcontainers.utility.DockerImageName;

@SpringBootTest(classes = ProducerApplication.class)
@Testcontainers
public class KafkaProducerIntegrationTest {
  static KafkaContainer kafka;

  @BeforeAll
  static void startKafka(){
    kafka = new KafkaContainer(DockerImageName.parse("confluentinc/cp-kafka:7.5.0"));
    kafka.start();
  }


  @AfterAll
  static void stopKafka(){
    kafka.stop();
  }
  @DynamicPropertySource
  static void kafkaProperties(DynamicPropertyRegistry registry){
    registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
  }
  @Autowired
  private KafkaTemplate<String , TelemetryEvent> kafkaTemplate;
  @Test
  void  producerSendMassageToKafkaTest(){
    TelemetryEvent telemetryEvent = new TelemetryEvent("carr99", Instant.now(),90.7,100.3,50 );
    kafkaTemplate.send("telemetry.raw" ,telemetryEvent.deviceId(),telemetryEvent);
    Map<String,Object> consumerProps = Map.of(
        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, kafka.getBootstrapServers(),
        ConsumerConfig.GROUP_ID_CONFIG, "testGroup",
        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
        ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
        ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, TelemetryDeserializer.class,
        ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false"
    );
    DefaultKafkaConsumerFactory<String, TelemetryEvent> consumerFactory =
        new DefaultKafkaConsumerFactory<>(consumerProps);

    var consumer = consumerFactory.createConsumer();
    consumer.subscribe(List.of("telemetry.raw"));
    ConsumerRecord<String, TelemetryEvent> record =
        KafkaTestUtils.getSingleRecord(consumer, "telemetry.raw");
    assertThat(record.key()).isEqualTo("carr99");
    assertThat(record.value().speed()).isEqualTo(50.0);
  }
  }