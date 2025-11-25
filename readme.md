# Telemetry Processing Project

## Overview

This is a **multi-module Spring Boot project** that demonstrates a telemetry processing pipeline using Kafka. The system consists of three main modules:

1. **Producer Service** (`producer-service`):
    - Generates and sends telemetry events to Kafka (`telemetry.raw` topic) every 5 seconds.
    - Uses a custom `TelemetrySerializer` to serialize Java objects with `Instant` timestamps.
    - Includes unit and integration tests with Testcontainers.

2. **Integration Service** (`integration-service`):
    - Consumes telemetry events from `telemetry.raw`.
    - Processes/transforms the data.
    - Produces processed events to `telemetry.processed`.
    - Includes unit and integration tests with Testcontainers.
    - Supports central exception handling and logging.

3. **Common Module** (`common`):
    - Contains shared DTOs (e.g., `TelemetryEvent`) and utility classes.
    - Ensures consistent serialization/deserialization across services.

---

## Features

- **Kafka Integration** using Spring Kafka
- **Custom Serializer/Deserializer** for `TelemetryEvent` objects
- **Unit and Integration Testing**:
    - Unit tests mock dependencies (KafkaTemplate) for fast feedback.
    - Integration tests use Testcontainers to spin up a real Kafka broker.
- **Central Logging** with SLF4J / Logback
- **Supports Java 17** and Spring Boot 4.x
- **Dockerized Kafka (Testcontainers)** for reproducible testing

---



