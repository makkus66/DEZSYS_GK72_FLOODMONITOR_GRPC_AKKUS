package com.example.floodmonitor.grpc.error;

import com.example.floodmonitor.exception.BadRequestException;
import com.example.floodmonitor.exception.NotFoundException;
import io.grpc.Status;
import io.grpc.StatusException;
import io.grpc.StatusRuntimeException;

/** Zentrale Zuordnung: Java-Exception -> gRPC-Status. */
public final class GrpcStatusMapper {

    private GrpcStatusMapper() {
    }

    public static Status toStatus(Throwable error) {
        if (error instanceof StatusRuntimeException e) {
            return e.getStatus();
        }
        if (error instanceof StatusException e) {
            return e.getStatus();
        }
        if (error instanceof NotFoundException) {
            return Status.NOT_FOUND.withDescription(error.getMessage());
        }
        if (error instanceof BadRequestException || error instanceof IllegalArgumentException) {
            return Status.INVALID_ARGUMENT.withDescription(error.getMessage());
        }
        // keine internen Details oder Stacktraces an den Client
        return Status.INTERNAL.withDescription("Interner Serverfehler");
    }
}