package com.example.floodmonitor;

import com.example.floodmonitor.model.Location;
import com.example.floodmonitor.model.Measurement;
import com.example.floodmonitor.model.Station;
import com.example.floodmonitor.model.StationStatus;
import com.example.floodmonitor.model.WarningLevel;
import com.example.floodmonitor.service.WarningLevelService;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.junit.jupiter.api.Assertions.assertEquals;

class WarningLevelServiceTest {

    // feste Uhr, damit "veraltet" immer gleich berechnet wird
    private static final Instant NOW = Instant.parse("2026-05-01T12:00:00Z");
    private final WarningLevelService service = new WarningLevelService(Clock.fixed(NOW, ZoneOffset.UTC));

    // Warnwert 450 cm, kritischer Wert 600 cm
    private final Station station = new Station("ST-TEST", "Teststation", "Donau",
            new Location(48.0, 16.0), 280, 450, 600, true, StationStatus.ONLINE);

    private Measurement measurement(double waterLevel, Instant timestamp) {
        return new Measurement("ST-TEST", timestamp, waterLevel, 0, 0, 10, 100,
                StationStatus.ONLINE, null);
    }

    private Measurement withWaterLevel(double waterLevel) {
        return measurement(waterLevel, NOW);
    }

    @Test
    void normalBelowWarningLevel() {
        assertEquals(WarningLevel.NORMAL, service.calculate(station, withWaterLevel(449.9)));
    }

    @Test
    void warningFromWarningLevel() {
        assertEquals(WarningLevel.WARNING, service.calculate(station, withWaterLevel(450)));
    }

    @Test
    void warningJustBelowCriticalLevel() {
        assertEquals(WarningLevel.WARNING, service.calculate(station, withWaterLevel(599.9)));
    }

    @Test
    void criticalFromCriticalLevel() {
        assertEquals(WarningLevel.CRITICAL, service.calculate(station, withWaterLevel(600)));
    }

    @Test
    void unknownWithoutMeasurement() {
        assertEquals(WarningLevel.UNKNOWN, service.calculate(station, null));
    }

    @Test
    void measurementExactlyFiveMinutesOldIsStillValid() {
        Instant fiveMinutesAgo = NOW.minus(WarningLevelService.MAX_AGE);
        assertEquals(WarningLevel.NORMAL, service.calculate(station, measurement(300, fiveMinutesAgo)));
    }

    @Test
    void measurementOlderThanFiveMinutesIsUnknown() {
        Instant tooOld = NOW.minus(WarningLevelService.MAX_AGE).minusSeconds(1);
        assertEquals(WarningLevel.UNKNOWN, service.calculate(station, measurement(700, tooOld)));
    }
}