package com.heartbeat.server;

import com.heartbeat.grpc.HeartbeatRequest;
import com.heartbeat.grpc.HeartbeatResponse;
import com.heartbeat.grpc.HeartbeatServiceGrpc;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.stub.StreamObserver;

import java.io.IOException;
import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/**
 * Minimal gRPC server that responds to Heartbeat RPCs with "Server is alive".
 */
public final class HeartbeatServer {

    private static final Logger LOGGER = Logger.getLogger(HeartbeatServer.class.getName());
    private static final String ALIVE_MESSAGE = "Server is alive";

    private final int port;
    private final Server server;

    public HeartbeatServer(int port) {
        this.port = port;
        this.server = ServerBuilder.forPort(port)
            .addService(new HeartbeatServiceImpl())
            .build();
    }

    public void start() throws IOException {
        server.start();
        LOGGER.info("HeartbeatServer started, listening on port " + port);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOGGER.info("Shutdown hook: stopping HeartbeatServer");
            try {
                HeartbeatServer.this.stop();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                LOGGER.warning("Interrupted during server shutdown");
            }
        }, "server-shutdown-hook"));
    }

    public void stop() throws InterruptedException {
        if (server != null) {
            server.shutdown().awaitTermination(5, TimeUnit.SECONDS);
        }
    }

    /** Blocks the calling thread until the server shuts down. */
    public void blockUntilShutdown() throws InterruptedException {
        if (server != null) {
            server.awaitTermination();
        }
    }

    static final class HeartbeatServiceImpl extends HeartbeatServiceGrpc.HeartbeatServiceImplBase {
        @Override
        public void heartbeat(HeartbeatRequest request,
                              StreamObserver<HeartbeatResponse> responseObserver) {
            LOGGER.fine("Heartbeat received from clientId=" + request.getClientId());
            HeartbeatResponse response = HeartbeatResponse.newBuilder()
                .setMessage(ALIVE_MESSAGE)
                .setServerTimestampMs(System.currentTimeMillis())
                .build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();
        }
    }
}
