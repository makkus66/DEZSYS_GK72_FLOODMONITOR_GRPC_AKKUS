package com.example.floodmonitor.grpc;

import com.example.floodmonitor.grpc.error.GrpcExceptionInterceptor;
import com.example.floodmonitor.grpc.mapper.GrpcMapper;
import com.example.floodmonitor.grpc.server.FloodMonitorGrpcService;
import com.example.floodmonitor.grpc.v1.FloodMonitorServiceGrpc;
import com.example.floodmonitor.grpc.v1.GetLatestMeasurementRequest;
import com.example.floodmonitor.grpc.v1.GetStationRequest;
import com.example.floodmonitor.grpc.v1.ListAlertsRequest;
import com.example.floodmonitor.grpc.v1.ListMeasurementsRequest;
import com.example.floodmonitor.grpc.v1.ListMeasurementsResponse;
import com.example.floodmonitor.grpc.v1.ListStationsRequest;
import com.example.floodmonitor.grpc.v1.ListStationsResponse;
import com.example.floodmonitor.grpc.v1.Measurement;
import com.example.floodmonitor.grpc.v1.Station;
import com.example.floodmonitor.grpc.v1.SubscribeMeasurementsRequest;
import com.example.floodmonitor.grpc.v1.WarningLevel;
import com.example.floodmonitor.model.StationStatus;
import com.example.floodmonitor.repository.MeasurementRepository;
import com.example.floodmonitor.service.MeasurementPublisher;
import io.grpc.ManagedChannel;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.grpc.inprocess.InProcessChannelBuilder;
import io.grpc.inprocess.InProcessServerBuilder;
import io.grpc.stub.ClientCallStreamObserver;
import io.grpc.stub.ClientResponseObserver;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Iterator;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * gRPC-Integrationstests: echte Aufrufe über generierte Stubs,
 * In-Process-Server und -Channel, Simulator aus, feste Uhr und feste Testdaten.
 */
@SpringBootTest(properties = {"simulation.enabled=false", "grpc.server.enabled=false"})
class FloodMonitorGrpcTest {

    private static final Instant T1 = Instant.parse("2026-05-01T08:00:00Z");
    private static final Instant T2 = Instant.parse("2026-05-01T10:00:00Z");
    private static final Instant T3 = Instant.parse("2026-05-01T12:00:00Z");
    private static final Instant NOW = Instant.parse("2026-05-01T12:01:00Z");

    @TestConfiguration
    static class FixedClockConfig {
        @Bean
        @Primary
        Clock testClock() {
            return Clock.fixed(NOW, ZoneOffset.UTC);
        }
    }

    @Autowired
    private FloodMonitorGrpcService grpcService;
    @Autowired
    private GrpcExceptionInterceptor exceptionInterceptor;
    @Autowired
    private MeasurementRepository measurementRepository;
    @Autowired
    private MeasurementPublisher publisher;
    @Autowired
    private GrpcMapper mapper;

    private Server server;
    private ManagedChannel channel;
    private FloodMonitorServiceGrpc.FloodMonitorServiceBlockingStub blockingStub;
    private FloodMonitorServiceGrpc.FloodMonitorServiceStub asyncStub;

    @BeforeEach
    void setUp() throws Exception {
        measurementRepository.deleteAll();
        save("ST-001", T1, 300, com.example.floodmonitor.model.WarningLevel.NORMAL);
        save("ST-001", T2, 310, com.example.floodmonitor.model.WarningLevel.NORMAL);
        save("ST-001", T3, 320, com.example.floodmonitor.model.WarningLevel.NORMAL);

        String name = InProcessServerBuilder.generateName();
        server = InProcessServerBuilder.forName(name)
                .directExecutor()
                .addService(ServerInterceptors.intercept(grpcService, exceptionInterceptor))
                .build()
                .start();
        channel = InProcessChannelBuilder.forName(name).directExecutor().build();
        blockingStub = FloodMonitorServiceGrpc.newBlockingStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS);
        asyncStub = FloodMonitorServiceGrpc.newStub(channel);
    }

    @AfterEach
    void tearDown() throws Exception {
        channel.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
        await(() -> publisher.subscriberCount() == 0);
    }

    // ---------- Hilfsmethoden ----------

    private com.example.floodmonitor.model.Measurement save(String stationId, Instant timestamp, double waterLevel,
                                                            com.example.floodmonitor.model.WarningLevel level) {
        com.example.floodmonitor.model.Measurement m = new com.example.floodmonitor.model.Measurement(
                stationId, timestamp, waterLevel, waterLevel * 2.5, 2.0, 12.0, 80, StationStatus.ONLINE, level);
        measurementRepository.save(m);
        return m;
    }

    /** wie der Simulator: speichern und an Abonnenten verteilen */
    private void publish(String stationId, double waterLevel, com.example.floodmonitor.model.WarningLevel level) {
        publisher.publish(save(stationId, NOW, waterLevel, level));
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long end = System.currentTimeMillis() + 5000;
        while (!condition.getAsBoolean()) {
            if (System.currentTimeMillis() > end) {
                throw new AssertionError("Bedingung nicht rechtzeitig erfüllt");
            }
            Thread.sleep(20);
        }
    }

    private static Status.Code codeOf(Runnable call) {
        StatusRuntimeException e = assertThrows(StatusRuntimeException.class, call::run);
        return e.getStatus().getCode();
    }

    private ListMeasurementsRequest.Builder measurementsOf(String stationId) {
        return ListMeasurementsRequest.newBuilder().setStationId(stationId);
    }

    /** sammelt gestreamte Messwerte in einer Queue */
    private static class Collector implements ClientResponseObserver<SubscribeMeasurementsRequest, Measurement> {
        final BlockingQueue<Measurement> received = new LinkedBlockingQueue<>();
        final AtomicReference<Throwable> error = new AtomicReference<>();
        ClientCallStreamObserver<SubscribeMeasurementsRequest> call;

        @Override
        public void beforeStart(ClientCallStreamObserver<SubscribeMeasurementsRequest> requestStream) {
            call = requestStream;
        }

        @Override
        public void onNext(Measurement value) {
            received.add(value);
        }

        @Override
        public void onError(Throwable t) {
            error.set(t);
        }

        @Override
        public void onCompleted() {
        }
    }

    private Collector subscribe(SubscribeMeasurementsRequest request) throws InterruptedException {
        Collector collector = new Collector();
        int before = publisher.subscriberCount();
        asyncStub.subscribeMeasurements(request, collector);
        await(() -> publisher.subscriberCount() == before + 1);
        return collector;
    }

    // ---------- 1-3: Stationen ----------

    @Test
    void listAllStations() {
        ListStationsResponse response = blockingStub.listStations(ListStationsRequest.getDefaultInstance());
        assertEquals(4, response.getStationsCount());
        assertEquals("ST-001", response.getStations(0).getId());
    }

    @Test
    void getExistingStation() {
        Station station = blockingStub.getStation(GetStationRequest.newBuilder().setStationId("ST-001").build());
        assertEquals("Wien Reichsbrücke", station.getName());
        assertEquals("Donau", station.getRiver());
    }
    @Test
    void stationContainsCurrentWarningLevel() {
        Station station = blockingStub.getStation(GetStationRequest.newBuilder().setStationId("ST-001").build());
        assertEquals(WarningLevel.WARNING_LEVEL_NORMAL, station.getCurrentWarningLevel());
    }

    @Test
    void unknownStationReturnsNotFound() {
        assertEquals(Status.Code.NOT_FOUND, codeOf(() ->
                blockingStub.getStation(GetStationRequest.newBuilder().setStationId("ST-999").build())));
    }

    @Test
    void missingStationIdReturnsInvalidArgument() {
        assertEquals(Status.Code.INVALID_ARGUMENT, codeOf(() ->
                blockingStub.getStation(GetStationRequest.getDefaultInstance())));
    }

    // ---------- 4-6, 9, 10: Messwerte ----------

    @Test
    void latestMeasurement() {
        Measurement latest = blockingStub.getLatestMeasurement(
                GetLatestMeasurementRequest.newBuilder().setStationId("ST-001").build());
        assertEquals(320.0, latest.getWaterLevel());
        assertEquals(T3, mapper.toInstant(latest.getTimestamp()));
    }

    @Test
    void filterMeasurementsByTimePeriod() {
        ListMeasurementsResponse response = blockingStub.listMeasurements(measurementsOf("ST-001")
                .setFromTime(mapper.toTimestamp(Instant.parse("2026-05-01T09:00:00Z")))
                .setToTime(mapper.toTimestamp(Instant.parse("2026-05-01T11:00:00Z")))
                .build());
        assertEquals(1, response.getMeasurementsCount());
        assertEquals(310.0, response.getMeasurements(0).getWaterLevel());
    }

    @Test
    void fromAfterToIsRejected() {
        assertEquals(Status.Code.INVALID_ARGUMENT, codeOf(() -> blockingStub.listMeasurements(measurementsOf("ST-001")
                .setFromTime(mapper.toTimestamp(T3))
                .setToTime(mapper.toTimestamp(T1))
                .build())));
    }

    @Test
    void defaultLimitAndLimitRange() {
        for (int i = 0; i < 150; i++) {
            save("ST-002", NOW.minusSeconds(150 - i), 300 + i, com.example.floodmonitor.model.WarningLevel.NORMAL);
        }
        // ohne limit -> Standard 100, und zwar die neuesten
        ListMeasurementsResponse defaults = blockingStub.listMeasurements(measurementsOf("ST-002").build());
        assertEquals(100, defaults.getMeasurementsCount());
        assertEquals(449.0, defaults.getMeasurements(99).getWaterLevel());

        assertEquals(150, blockingStub.listMeasurements(measurementsOf("ST-002").setLimit(1000).build())
                .getMeasurementsCount());
        assertEquals(Status.Code.INVALID_ARGUMENT, codeOf(() ->
                blockingStub.listMeasurements(measurementsOf("ST-002").setLimit(0).build())));
        assertEquals(Status.Code.INVALID_ARGUMENT, codeOf(() ->
                blockingStub.listMeasurements(measurementsOf("ST-002").setLimit(1001).build())));
    }

    @Test
    void emptyListWhenNothingMatches() {
        ListMeasurementsResponse response = blockingStub.listMeasurements(measurementsOf("ST-001")
                .setFromTime(mapper.toTimestamp(Instant.parse("2020-01-01T00:00:00Z")))
                .setToTime(mapper.toTimestamp(Instant.parse("2020-01-02T00:00:00Z")))
                .build());
        assertEquals(0, response.getMeasurementsCount());
    }

    // ---------- 7: Presence ----------

    @Test
    void omittedIsActiveDiffersFromFalse() {
        ListStationsResponse all = blockingStub.listStations(ListStationsRequest.getDefaultInstance());
        ListStationsResponse inactive = blockingStub.listStations(
                ListStationsRequest.newBuilder().setIsActive(false).build());

        assertEquals(4, all.getStationsCount());
        assertEquals(1, inactive.getStationsCount());
        assertEquals("ST-004", inactive.getStations(0).getId());
    }

    // ---------- 8: Warnstufen über gRPC ----------

    @Test
    void warningLevelsAreCalculatedOnServer() {
        save("ST-002", NOW, 550, com.example.floodmonitor.model.WarningLevel.WARNING);    // Warnwert ST-002 = 550
        save("ST-003", NOW, 450, com.example.floodmonitor.model.WarningLevel.CRITICAL);   // kritisch ST-003 = 450

        assertEquals("ST-001", blockingStub.listStations(ListStationsRequest.newBuilder()
                .setWarningLevel(WarningLevel.WARNING_LEVEL_NORMAL).build()).getStations(0).getId());
        assertEquals("ST-002", blockingStub.listStations(ListStationsRequest.newBuilder()
                .setWarningLevel(WarningLevel.WARNING_LEVEL_WARNING).build()).getStations(0).getId());
        assertEquals("ST-003", blockingStub.listStations(ListStationsRequest.newBuilder()
                .setWarningLevel(WarningLevel.WARNING_LEVEL_CRITICAL).build()).getStations(0).getId());

        assertEquals(2, blockingStub.listAlerts(ListAlertsRequest.getDefaultInstance()).getAlertsCount());
        assertEquals(Status.Code.INVALID_ARGUMENT, codeOf(() -> blockingStub.listStations(ListStationsRequest.newBuilder()
                .setWarningLevel(WarningLevel.WARNING_LEVEL_UNSPECIFIED).build())));
    }

    // ---------- 11-14: Streaming ----------

    @Test
    void subscriptionDeliversMultipleNewMeasurements() throws Exception {
        Collector collector = subscribe(SubscribeMeasurementsRequest.newBuilder().setStationId("ST-001").build());

        publish("ST-001", 321, com.example.floodmonitor.model.WarningLevel.NORMAL);
        publish("ST-001", 322, com.example.floodmonitor.model.WarningLevel.NORMAL);
        publish("ST-001", 323, com.example.floodmonitor.model.WarningLevel.NORMAL);

        assertEquals(321.0, collector.received.poll(2, TimeUnit.SECONDS).getWaterLevel());
        assertEquals(322.0, collector.received.poll(2, TimeUnit.SECONDS).getWaterLevel());
        assertEquals(323.0, collector.received.poll(2, TimeUnit.SECONDS).getWaterLevel());
        assertNull(collector.error.get());
        // alte Messwerte (300, 310, 320) wurden nicht nachgeliefert
        assertTrue(collector.received.isEmpty());
        collector.call.cancel("Test fertig", null);
    }

    @Test
    void subscriptionExcludesOtherStationsAndWarningLevels() throws Exception {
        Collector collector = subscribe(SubscribeMeasurementsRequest.newBuilder()
                .setStationId("ST-001")
                .setWarningLevel(WarningLevel.WARNING_LEVEL_WARNING)
                .build());

        publish("ST-002", 600, com.example.floodmonitor.model.WarningLevel.WARNING);   // andere Station
        publish("ST-001", 330, com.example.floodmonitor.model.WarningLevel.NORMAL);    // andere Warnstufe
        publish("ST-001", 460, com.example.floodmonitor.model.WarningLevel.WARNING);   // passt

        Measurement first = collector.received.poll(2, TimeUnit.SECONDS);
        assertNotNull(first);
        assertEquals("ST-001", first.getStationId());
        assertEquals(460.0, first.getWaterLevel());
        assertTrue(collector.received.isEmpty());
        collector.call.cancel("Test fertig", null);
    }

    @Test
    void subscriptionIsRemovedAfterClientCancellation() throws Exception {
        Collector collector = subscribe(SubscribeMeasurementsRequest.newBuilder().setStationId("ST-001").build());
        assertEquals(1, grpcService.activeSubscriptions());

        collector.call.cancel("Client bricht ab", null);

        await(() -> publisher.subscriberCount() == 0);
        await(() -> grpcService.activeSubscriptions() == 0);
    }

    @Test
    void deadlineExceededForDelayedStream() throws Exception {
        // Es kommen absichtlich keine neuen Messwerte -> der Stream wartet länger als die Deadline
        Iterator<Measurement> stream = FloodMonitorServiceGrpc.newBlockingStub(channel)
                .withDeadlineAfter(300, TimeUnit.MILLISECONDS)
                .subscribeMeasurements(SubscribeMeasurementsRequest.newBuilder().setStationId("ST-001").build());

        assertEquals(Status.Code.DEADLINE_EXCEEDED, codeOf(stream::hasNext));
        await(() -> publisher.subscriberCount() == 0);   // Abo wurde aufgeräumt
    }

    @Test
    void subscribeToUnknownStationReturnsNotFound() {
        Iterator<Measurement> stream = blockingStub.subscribeMeasurements(
                SubscribeMeasurementsRequest.newBuilder().setStationId("ST-999").build());
        assertEquals(Status.Code.NOT_FOUND, codeOf(stream::hasNext));
    }
}