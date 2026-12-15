package com.example.floodmonitor.grpc.server;

import com.example.floodmonitor.grpc.mapper.GrpcMapper;
import com.example.floodmonitor.model.Measurement;
import com.example.floodmonitor.model.WarningLevel;
import com.example.floodmonitor.service.MeasurementPublisher;
import io.grpc.Status;
import io.grpc.stub.ServerCallStreamObserver;

import java.util.ArrayDeque;
import java.util.Queue;
import java.util.function.Consumer;

/**
 * Ein aktives Abo eines Clients (Server-Streaming).
 * Alle Methoden sind synchronized: es schreibt immer nur ein Thread
 * gleichzeitig in den StreamObserver.
 */
class MeasurementSubscription implements Consumer<Measurement> {

    private final String stationId;
    private final WarningLevel warningLevel;   // null = alle Warnstufen
    private final ServerCallStreamObserver<com.example.floodmonitor.grpc.v1.Measurement> observer;
    private final GrpcMapper mapper;
    private final int capacity;
    private final Consumer<MeasurementSubscription> onClose;

    // begrenzter Puffer für Messwerte, die der Client noch nicht annehmen konnte
    private final Queue<com.example.floodmonitor.grpc.v1.Measurement> buffer = new ArrayDeque<>();
    private Runnable unsubscribe = () -> { };
    private boolean closed;

    MeasurementSubscription(String stationId,
                            WarningLevel warningLevel,
                            ServerCallStreamObserver<com.example.floodmonitor.grpc.v1.Measurement> observer,
                            GrpcMapper mapper,
                            int capacity,
                            Consumer<MeasurementSubscription> onClose) {
        this.stationId = stationId;
        this.warningLevel = warningLevel;
        this.observer = observer;
        this.mapper = mapper;
        this.capacity = capacity;
        this.onClose = onClose;
    }

    /** Muss noch innerhalb der gRPC-Methode aufgerufen werden. */
    synchronized void start(MeasurementPublisher publisher) {
        observer.setOnReadyHandler(this::drain);      // Client kann wieder Daten annehmen
        observer.setOnCancelHandler(this::cancel);    // Client bricht ab oder Deadline läuft ab
        unsubscribe = publisher.subscribe(this);      // ab jetzt kommen nur NEUE Messwerte
        if (observer.isCancelled()) {
            cancel();
        }
    }

    /** Wird vom Publisher für jeden neuen Messwert aufgerufen. */
    @Override
    public synchronized void accept(Measurement measurement) {
        if (closed || !matches(measurement)) {
            return;
        }
        if (buffer.size() >= capacity) {
            fail(Status.RESOURCE_EXHAUSTED.withDescription(
                    "Client ist zu langsam: Puffer mit " + capacity + " Messwerten ist voll"));
            return;
        }
        buffer.add(mapper.toProto(measurement));
        drain();
    }

    private boolean matches(Measurement measurement) {
        return stationId.equals(measurement.getStationId())
                && (warningLevel == null || warningLevel == measurement.getWarningLevel());
    }

    /** Schickt Messwerte nur, solange der Client bereit ist (Flow Control). */
    private synchronized void drain() {
        while (!closed && observer.isReady() && !buffer.isEmpty()) {
            observer.onNext(buffer.poll());
        }
    }

    /** Client hat abgebrochen: kein onNext/onError/onCompleted mehr, nur aufräumen. */
    private synchronized void cancel() {
        release();
    }

    /** Server fährt herunter: Stream normal beenden. */
    synchronized void complete() {
        if (closed) {
            return;
        }
        release();
        observer.onCompleted();
    }

    private void fail(Status status) {
        release();
        observer.onError(status.asRuntimeException());
    }

    private void release() {
        if (closed) {
            return;
        }
        closed = true;
        buffer.clear();
        unsubscribe.run();
        onClose.accept(this);
    }
}