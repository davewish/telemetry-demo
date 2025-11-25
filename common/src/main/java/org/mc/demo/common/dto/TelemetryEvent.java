package org.mc.demo.common.dto;

import java.time.Instant;

public record TelemetryEvent(String deviceId, Instant timestamp, double latitude, double longitude,
                             double speed) {

}
