package com.example.floodmonitor.grpc.mapper;

import com.example.floodmonitor.exception.BadRequestException;
import com.example.floodmonitor.model.Alert;
import com.example.floodmonitor.model.Location;
import com.example.floodmonitor.model.Measurement;
import com.example.floodmonitor.model.Station;
import com.example.floodmonitor.model.StationStatus;
import com.example.floodmonitor.model.WarningLevel;
import com.google.protobuf.Timestamp;
import org.springframework.stereotype.Component;

import java.time.DateTimeException;
import java.time.Instant;

/**
 * Wandelt Domänenobjekte (model) in Protocol-Buffer-Nachrichten (grpc.v1) um und zurück.
 * Die generierten Klassen heißen gleich wie die Domänenklassen,
 * deshalb werden sie hier mit vollem Paketnamen geschrieben.
 */
@Component
public class GrpcMapper {

    // ---------- Domäne -> Protobuf ----------

    public com.example.floodmonitor.grpc.v1.Station toProto(Station station) {
        com.example.floodmonitor.grpc.v1.Station.Builder builder = com.example.floodmonitor.grpc.v1.Station.newBuilder()
                .setId(station.getId())
                .setName(station.getName())
                .setRiver(station.getRiver())
                .setNormalWaterLevel(station.getNormalWaterLevel())
                .setWarningWaterLevel(station.getWarningWaterLevel())
                .setCriticalWaterLevel(station.getCriticalWaterLevel())
                .setIsActive(station.isActive())
                .setStatus(toProto(station.getStatus()));
        if (station.getLocation() != null) {
            builder.setLocation(toProto(station.getLocation()));
        }
        return builder.build();
    }

    public com.example.floodmonitor.grpc.v1.Location toProto(Location location) {
        return com.example.floodmonitor.grpc.v1.Location.newBuilder()
                .setLatitude(location.getLatitude())
                .setLongitude(location.getLongitude())
                .build();
    }

    public com.example.floodmonitor.grpc.v1.Measurement toProto(Measurement measurement) {
        com.example.floodmonitor.grpc.v1.Measurement.Builder builder = com.example.floodmonitor.grpc.v1.Measurement.newBuilder()
                .setStationId(measurement.getStationId())
                .setWaterLevel(measurement.getWaterLevel())
                .setFlowRate(measurement.getFlowRate())
                .setRainfall(measurement.getRainfall())
                .setTemperature(measurement.getTemperature())
                .setBatteryLevel(measurement.getBatteryLevel())
                .setStatus(toProto(measurement.getStatus()))
                .setWarningLevel(toProto(measurement.getWarningLevel()));
        if (measurement.getTimestamp() != null) {
            builder.setTimestamp(toTimestamp(measurement.getTimestamp()));
        }
        return builder.build();
    }

    public com.example.floodmonitor.grpc.v1.Alert toProto(Alert alert) {
        com.example.floodmonitor.grpc.v1.Alert.Builder builder = com.example.floodmonitor.grpc.v1.Alert.newBuilder()
                .setStationId(alert.getStationId())
                .setStationName(alert.getStationName())
                .setRiver(alert.getRiver())
                .setWaterLevel(alert.getWaterLevel())
                .setWarningLevel(toProto(alert.getWarningLevel()));
        if (alert.getTimestamp() != null) {
            builder.setTimestamp(toTimestamp(alert.getTimestamp()));
        }
        return builder.build();
    }

    public com.example.floodmonitor.grpc.v1.WarningLevel toProto(WarningLevel level) {
        if (level == null) {
            return com.example.floodmonitor.grpc.v1.WarningLevel.WARNING_LEVEL_UNSPECIFIED;
        }
        return switch (level) {
            case NORMAL -> com.example.floodmonitor.grpc.v1.WarningLevel.WARNING_LEVEL_NORMAL;
            case WARNING -> com.example.floodmonitor.grpc.v1.WarningLevel.WARNING_LEVEL_WARNING;
            case CRITICAL -> com.example.floodmonitor.grpc.v1.WarningLevel.WARNING_LEVEL_CRITICAL;
            case UNKNOWN -> com.example.floodmonitor.grpc.v1.WarningLevel.WARNING_LEVEL_UNKNOWN;
        };
    }

    public com.example.floodmonitor.grpc.v1.StationStatus toProto(StationStatus status) {
        if (status == null) {
            return com.example.floodmonitor.grpc.v1.StationStatus.STATION_STATUS_UNSPECIFIED;
        }
        return switch (status) {
            case ONLINE -> com.example.floodmonitor.grpc.v1.StationStatus.STATION_STATUS_ONLINE;
            case MAINTENANCE -> com.example.floodmonitor.grpc.v1.StationStatus.STATION_STATUS_MAINTENANCE;
            case OFFLINE -> com.example.floodmonitor.grpc.v1.StationStatus.STATION_STATUS_OFFLINE;
        };
    }

    public Timestamp toTimestamp(Instant instant) {
        return Timestamp.newBuilder()
                .setSeconds(instant.getEpochSecond())
                .setNanos(instant.getNano())
                .build();
    }

    // ---------- Protobuf -> Domäne ----------

    /** Warnstufe aus einem Filter. UNSPECIFIED oder unbekannte Werte sind ungültig. */
    public WarningLevel toDomainFilter(com.example.floodmonitor.grpc.v1.WarningLevel level) {
        return switch (level) {
            case WARNING_LEVEL_NORMAL -> WarningLevel.NORMAL;
            case WARNING_LEVEL_WARNING -> WarningLevel.WARNING;
            case WARNING_LEVEL_CRITICAL -> WarningLevel.CRITICAL;
            case WARNING_LEVEL_UNKNOWN -> WarningLevel.UNKNOWN;
            case WARNING_LEVEL_UNSPECIFIED ->
                    throw new BadRequestException("warning_level darf nicht WARNING_LEVEL_UNSPECIFIED sein");
            case UNRECOGNIZED -> throw new BadRequestException("Unbekannter Wert für warning_level");
        };
    }

    public StationStatus toDomain(com.example.floodmonitor.grpc.v1.StationStatus status) {
        return switch (status) {
            case STATION_STATUS_ONLINE -> StationStatus.ONLINE;
            case STATION_STATUS_MAINTENANCE -> StationStatus.MAINTENANCE;
            case STATION_STATUS_OFFLINE -> StationStatus.OFFLINE;
            case STATION_STATUS_UNSPECIFIED, UNRECOGNIZED -> null;
        };
    }

    public Instant toInstant(Timestamp timestamp) {
        if (timestamp.getNanos() < 0 || timestamp.getNanos() > 999_999_999) {
            throw new BadRequestException("Ungültiger Zeitstempel");
        }
        try {
            return Instant.ofEpochSecond(timestamp.getSeconds(), timestamp.getNanos());
        } catch (DateTimeException e) {
            throw new BadRequestException("Ungültiger Zeitstempel");
        }
    }

    public Measurement toDomain(com.example.floodmonitor.grpc.v1.Measurement proto) {
        return new Measurement(
                proto.getStationId(),
                proto.hasTimestamp() ? toInstant(proto.getTimestamp()) : null,
                proto.getWaterLevel(),
                proto.getFlowRate(),
                proto.getRainfall(),
                proto.getTemperature(),
                proto.getBatteryLevel(),
                toDomain(proto.getStatus()),
                proto.getWarningLevel() == com.example.floodmonitor.grpc.v1.WarningLevel.WARNING_LEVEL_UNSPECIFIED
                        ? null : toDomainFilter(proto.getWarningLevel()));
    }
    /** Station inklusive der aktuell berechneten Warnstufe (Feld 10, später hinzugefügt). */
    public com.example.floodmonitor.grpc.v1.Station toProto(Station station, WarningLevel currentWarningLevel) {
        return toProto(station).toBuilder()
                .setCurrentWarningLevel(toProto(currentWarningLevel))
                .build();
    }
}