package com.example.floodmonitor.service;

import com.example.floodmonitor.model.Measurement;
import com.example.floodmonitor.model.Station;
import com.example.floodmonitor.model.WarningLevel;
import org.springframework.stereotype.Service;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;

@Service
public class WarningLevelService {

    // Eine Messung ist veraltet, wenn sie älter als 5 Minuten ist
    public static final Duration MAX_AGE = Duration.ofMinutes(5);

    private final Clock clock;

    public WarningLevelService(Clock clock) {
        this.clock = clock;
    }

    public WarningLevel calculate(Station station, Measurement measurement) {
        if (measurement == null || measurement.getTimestamp() == null) {
            return WarningLevel.UNKNOWN;
        }
        if (measurement.getTimestamp().isBefore(Instant.now(clock).minus(MAX_AGE))) {
            return WarningLevel.UNKNOWN;
        }
        if (measurement.getWaterLevel() < 0) {
            return WarningLevel.UNKNOWN;
        }
        if (measurement.getWaterLevel() >= station.getCriticalWaterLevel()) {
            return WarningLevel.CRITICAL;
        }
        if (measurement.getWaterLevel() >= station.getWarningWaterLevel()) {
            return WarningLevel.WARNING;
        }
        return WarningLevel.NORMAL;
    }
}