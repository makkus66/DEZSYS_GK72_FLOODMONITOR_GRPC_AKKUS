package com.example.floodmonitor.grpc.error;

import io.grpc.ForwardingServerCallListener;
import io.grpc.Metadata;
import io.grpc.ServerCall;
import io.grpc.ServerCallHandler;
import io.grpc.ServerInterceptor;
import io.grpc.Status;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;

/**
 * Fängt alle Exceptions aus den gRPC-Methoden ab und beendet den Aufruf
 * mit dem passenden gRPC-Status (wie der GlobalExceptionHandler bei REST).
 */
@Component
public class GrpcExceptionInterceptor implements ServerInterceptor {

    private static final Logger log = LoggerFactory.getLogger(GrpcExceptionInterceptor.class);

    @Override
    public <ReqT, RespT> ServerCall.Listener<ReqT> interceptCall(ServerCall<ReqT, RespT> call,
                                                                 Metadata headers,
                                                                 ServerCallHandler<ReqT, RespT> next) {
        ServerCall.Listener<ReqT> delegate = next.startCall(call, headers);

        return new ForwardingServerCallListener.SimpleForwardingServerCallListener<>(delegate) {
            @Override
            public void onMessage(ReqT message) {
                try {
                    super.onMessage(message);
                } catch (RuntimeException e) {
                    closeWithError(call, e);
                }
            }

            @Override
            public void onHalfClose() {
                // hier wird bei Unary- und Server-Streaming-Aufrufen die Service-Methode ausgeführt
                try {
                    super.onHalfClose();
                } catch (RuntimeException e) {
                    closeWithError(call, e);
                }
            }
        };
    }

    private <ReqT, RespT> void closeWithError(ServerCall<ReqT, RespT> call, RuntimeException e) {
        Status status = GrpcStatusMapper.toStatus(e);
        if (status.getCode() == Status.Code.INTERNAL) {
            log.error("Unerwarteter Fehler in {}", call.getMethodDescriptor().getFullMethodName(), e);
        }
        try {
            call.close(status, new Metadata());
        } catch (IllegalStateException alreadyClosed) {
            // Aufruf war schon beendet: nichts mehr zu tun
        }
    }
}