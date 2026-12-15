package com.example.floodmonitor.grpc.server;

import com.example.floodmonitor.grpc.error.GrpcExceptionInterceptor;
import io.grpc.Server;
import io.grpc.ServerInterceptors;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.SmartLifecycle;
import org.springframework.stereotype.Component;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.concurrent.TimeUnit;

/** Startet und stoppt den gRPC-Server zusammen mit der Spring-Anwendung. */
@Component
@ConditionalOnProperty(name = "grpc.server.enabled", havingValue = "true", matchIfMissing = true)
public class GrpcServerRunner implements SmartLifecycle {

    private static final Logger log = LoggerFactory.getLogger(GrpcServerRunner.class);

    private final String host;
    private final int port;
    private final FloodMonitorGrpcService grpcService;
    private final GrpcExceptionInterceptor exceptionInterceptor;
    private Server server;

    public GrpcServerRunner(@Value("${grpc.server.host:0.0.0.0}") String host,
                            @Value("${grpc.server.port:9090}") int port,
                            FloodMonitorGrpcService grpcService,
                            GrpcExceptionInterceptor exceptionInterceptor) {
        this.host = host;
        this.port = port;
        this.grpcService = grpcService;
        this.exceptionInterceptor = exceptionInterceptor;
    }

    @Override
    public void start() {
        try {
            server = NettyServerBuilder.forAddress(new InetSocketAddress(host, port))
                    .addService(ServerInterceptors.intercept(grpcService, exceptionInterceptor))
                    .build()
                    .start();
            log.info("gRPC-Server läuft auf {}:{}", host, port);
        } catch (IOException e) {
            throw new IllegalStateException("gRPC-Server konnte auf Port " + port + " nicht starten", e);
        }
    }

    @Override
    public void stop() {
        if (server == null) {
            return;
        }
        grpcService.completeAllSubscriptions();
        server.shutdown();
        try {
            if (!server.awaitTermination(5, TimeUnit.SECONDS)) {
                server.shutdownNow();
            }
        } catch (InterruptedException e) {
            server.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("gRPC-Server gestoppt");
        server = null;
    }

    @Override
    public boolean isRunning() {
        return server != null && !server.isShutdown();
    }
}