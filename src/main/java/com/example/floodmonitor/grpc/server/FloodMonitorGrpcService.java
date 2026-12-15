package com.example.floodmonitor.grpc.server;

import com.example.floodmonitor.exception.BadRequestException;
import com.example.floodmonitor.grpc.mapper.GrpcMapper;
import com.example.floodmonitor.grpc.v1.FloodMonitorServiceGrpc;
import com.example.floodmonitor.grpc.v1.GetLatestMeasurementRequest;
import com.example.floodmonitor.grpc.v1.GetStationRequest;
import com.example.floodmonitor.grpc.v1.ListAlertsRequest;
import com.example.floodmonitor.grpc.v1.ListAlertsResponse;
import com.example.floodmonitor.grpc.v1.ListMeasurementsRequest;
import com.example.floodmonitor.grpc.v1.ListMeasurementsResponse;
import com.example.floodmonitor.grpc.v1.ListStationsRequest;
import com.example.floodmonitor.grpc.v1.ListStationsResponse;
import com.example.floodmonitor.grpc.v1.Measurement;
import com.example.floodmonitor.grpc.v1.Station;
import com.example.floodmonitor.grpc.v1.SubscribeMeasurementsRequest;
import com.example.floodmonitor.model.WarningLevel;
import com.example.floodmonitor.service.MeasurementPublisher;
import com.example.floodmonitor.service.MeasurementService;
import com.example.floodmonitor.service.StationService;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import org.springframework.stereotype.Component;

import java.time.Instant;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

/**
 * gRPC-Implementierung. Enthält keine Geschäftslogik:
 * liest den Request, ruft die Services auf und wandelt das Ergebnis mit dem Mapper um.
 */
@Component
public class FloodMonitorGrpcService extends FloodMonitorServiceGrpc.FloodMonitorServiceImplBase {

    static final int SUBSCRIPTION_BUFFER_SIZE = 100;

    private final StationService stationService;
    private final MeasurementService measurementService;
    private final MeasurementPublisher measurementPublisher;
    private final GrpcMapper mapper;
    private final Set<MeasurementSubscription> subscriptions = ConcurrentHashMap.newKeySet();

    public FloodMonitorGrpcService(StationService stationService,
                                   MeasurementService measurementService,
                                   MeasurementPublisher measurementPublisher,
                                   GrpcMapper mapper) {
        this.stationService = stationService;
        this.measurementService = measurementService;
        this.measurementPublisher = measurementPublisher;
        this.mapper = mapper;
    }

    @Override
    public void listStations(ListStationsRequest request, StreamObserver<ListStationsResponse> responseObserver) {
        String river = request.hasRiver() ? requireNotBlank(request.getRiver(), "river") : null;
        Boolean isActive = request.hasIsActive() ? request.getIsActive() : null;
        WarningLevel warningLevel = request.hasWarningLevel() ? mapper.toDomainFilter(request.getWarningLevel()) : null;

        ListStationsResponse.Builder response = ListStationsResponse.newBuilder();
        stationService.findStations(river, isActive, warningLevel)
                .forEach(station -> response.addStations(
                        mapper.toProto(station, stationService.currentWarningLevel(station))));

        responseObserver.onNext(response.build());
        responseObserver.onCompleted();
    }

    @Override
    public void getStation(GetStationRequest request, StreamObserver<Station> responseObserver) {
        String stationId = requireNotBlank(request.getStationId(), "station_id");
        com.example.floodmonitor.model.Station station = stationService.getStation(stationId);
        responseObserver.onNext(mapper.toProto(station, stationService.currentWarningLevel(station)));        responseObserver.onCompleted();
    }

    @Override
    public void getLatestMeasurement(GetLatestMeasurementRequest request, StreamObserver<Measurement> responseObserver) {
        String stationId = requireNotBlank(request.getStationId(), "station_id");
        responseObserver.onNext(mapper.toProto(measurementService.getLatest(stationId)));
        responseObserver.onCompleted();
    }

    @Override
    public void listMeasurements(ListMeasurementsRequest request, StreamObserver<ListMeasurementsResponse> responseObserver) {
        String stationId = requireNotBlank(request.getStationId(), "station_id");
        Instant from = request.hasFromTime() ? mapper.toInstant(request.getFromTime()) : null;
        Instant to = request.hasToTime() ? mapper.toInstant(request.getToTime()) : null;
        Integer limit = request.hasLimit() ? request.getLimit() : null;
        WarningLevel warningLevel = request.hasWarningLevel() ? mapper.toDomainFilter(request.getWarningLevel()) : null;

        ListMeasurementsResponse.Builder response = ListMeasurementsResponse.newBuilder();
        measurementService.getMeasurements(stationId, from, to, limit, warningLevel)
                .forEach(measurement -> response.addMeasurements(mapper.toProto(measurement)));

        responseObserver.onNext(response.build());
        responseObserver.onCompleted();
    }

    @Override
    public void listAlerts(ListAlertsRequest request, StreamObserver<ListAlertsResponse> responseObserver) {
        String river = request.hasRiver() ? requireNotBlank(request.getRiver(), "river") : null;
        WarningLevel warningLevel = request.hasWarningLevel() ? mapper.toDomainFilter(request.getWarningLevel()) : null;

        ListAlertsResponse.Builder response = ListAlertsResponse.newBuilder();
        measurementService.getAlerts(river, warningLevel)
                .forEach(alert -> response.addAlerts(mapper.toProto(alert)));

        responseObserver.onNext(response.build());
        responseObserver.onCompleted();
    }

    @Override
    public void subscribeMeasurements(SubscribeMeasurementsRequest request, StreamObserver<Measurement> responseObserver) {
        // zuerst prüfen, erst dann Messwerte senden
        String stationId = requireNotBlank(request.getStationId(), "station_id");
        stationService.getStation(stationId);
        WarningLevel warningLevel = request.hasWarningLevel() ? mapper.toDomainFilter(request.getWarningLevel()) : null;

        ServerCallStreamObserver<Measurement> observer = (ServerCallStreamObserver<Measurement>) responseObserver;
        MeasurementSubscription subscription = new MeasurementSubscription(
                stationId, warningLevel, observer, mapper, SUBSCRIPTION_BUFFER_SIZE, subscriptions::remove);
        subscriptions.add(subscription);
        subscription.start(measurementPublisher);
    }

    /** Beim Herunterfahren alle offenen Streams sauber beenden. */
    public void completeAllSubscriptions() {
        subscriptions.forEach(MeasurementSubscription::complete);
    }

    public int activeSubscriptions() {
        return subscriptions.size();
    }

    private String requireNotBlank(String value, String field) {
        if (value == null || value.isBlank()) {
            throw new BadRequestException(field + " fehlt");
        }
        return value;
    }
}