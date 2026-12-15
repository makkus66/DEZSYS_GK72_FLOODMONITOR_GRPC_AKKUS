package com.example.floodmonitor.grpc;

import com.example.floodmonitor.exception.BadRequestException;
import com.example.floodmonitor.grpc.mapper.GrpcMapper;
import com.example.floodmonitor.model.Measurement;
import com.example.floodmonitor.model.StationStatus;
import com.example.floodmonitor.model.WarningLevel;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Test 15: Zeitstempel und Enums bleiben beim Mapping erhalten. */
class GrpcMapperTest {

    private final GrpcMapper mapper = new GrpcMapper();

    @Test
    void timestampIsPreservedIncludingNanos() {
        Instant original = Instant.parse("2026-05-01T10:15:30.123456789Z");
        assertEquals(original, mapper.toInstant(mapper.toTimestamp(original)));
    }

    @Test
    void measurementRoundTripPreservesTimestampAndEnums() {
        Measurement original = new Measurement("ST-001", Instant.parse("2026-05-01T10:15:00Z"),
                318.4, 742.6, 12.7, 14.3, 87, StationStatus.MAINTENANCE, WarningLevel.WARNING);

        Measurement copy = mapper.toDomain(mapper.toProto(original));

        assertEquals(original.getTimestamp(), copy.getTimestamp());
        assertEquals(StationStatus.MAINTENANCE, copy.getStatus());
        assertEquals(WarningLevel.WARNING, copy.getWarningLevel());
        assertEquals(318.4, copy.getWaterLevel());
        assertEquals(87, copy.getBatteryLevel());
    }

    @Test
    void allWarningLevelsMapBothWays() {
        for (WarningLevel level : WarningLevel.values()) {
            assertEquals(level, mapper.toDomainFilter(mapper.toProto(level)));
        }
    }

    @Test
    void allStationStatusesMapBothWays() {
        for (StationStatus status : StationStatus.values()) {
            assertEquals(status, mapper.toDomain(mapper.toProto(status)));
        }
    }

    @Test
    void unspecifiedWarningLevelIsRejectedAsFilter() {
        assertThrows(BadRequestException.class, () -> mapper.toDomainFilter(
                com.example.floodmonitor.grpc.v1.WarningLevel.WARNING_LEVEL_UNSPECIFIED));
    }
}