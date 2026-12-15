package com.example.floodmonitor.service;

import com.example.floodmonitor.model.Measurement;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

/**
 * Verteilt neu gespeicherte Messwerte an alle aktiven Abonnenten.
 * Es gibt nur diesen einen Publisher und nur einen Simulator:
 * ein neues Abo startet keinen zusätzlichen Simulator.
 */
@Component
public class MeasurementPublisher {

    private static final Logger log = LoggerFactory.getLogger(MeasurementPublisher.class);

    // thread-sicher, weil Simulator und gRPC-Threads gleichzeitig zugreifen
    private final Set<Consumer<Measurement>> subscribers = ConcurrentHashMap.newKeySet();

    /** Meldet einen Abonnenten an. Der Rückgabewert meldet ihn wieder ab. */
    public Runnable subscribe(Consumer<Measurement> subscriber) {
        subscribers.add(subscriber);
        return () -> subscribers.remove(subscriber);
    }

    public void publish(Measurement measurement) {
        for (Consumer<Measurement> subscriber : subscribers) {
            try {
                subscriber.accept(measurement);
            } catch (RuntimeException e) {
                // ein fehlerhafter Abonnent darf die anderen nicht stören
                log.warn("Abonnent konnte Messwert nicht verarbeiten: {}", e.getMessage());
            }
        }
    }

    public int subscriberCount() {
        return subscribers.size();
    }
}