package com.heartbeat.client;

import com.heartbeat.grpc.HeartbeatRequest;
import com.heartbeat.grpc.HeartbeatResponse;
import com.heartbeat.grpc.HeartbeatServiceGrpc;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.StatusRuntimeException;

import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Level;
import java.util.logging.Logger;

/**
 * Minimal gRPC heartbeat client with two liveness checks:
 *
 * <ol>
 *   <li><b>Network liveness ({@code session.timeout.ms})</b> — the
 *       "heartbeat-thread" sends Heartbeat RPCs every
 *       {@code heartbeat.interval.ms} and checks the session timeout
 *       after each attempt. If no successful response arrives within
 *       {@code session.timeout.ms} the server is considered dead and
 *       {@code onSessionTimeout} fires.</li>
 *   <li><b>Application liveness ({@code max.poll.interval.ms})</b> — the
 *       application thread must call {@link #poll()} within
 *       {@code max.poll.interval.ms}. A dedicated "poll-timeout-monitor"
 *       thread sleeps until the earliest possible deadline (a self-
 *       rescheduling one-shot), so in steady state it wakes only once per
 *       {@code max.poll.interval.ms}. If the deadline is exceeded,
 *       {@code onPollTimeout} fires.</li>
 * </ol>
 *
 * Splitting the poll-timeout check onto its own thread keeps app-liveness
 * detection independent of RPC behavior — even if the heartbeat thread is
 * blocked or starved, a stuck application loop is still detected promptly.
 */
public final class HeartbeatClient implements AutoCloseable {

    private static final Logger LOGGER = Logger.getLogger(HeartbeatClient.class.getName());

    private final HeartbeatConfig config;
    private final Runnable onSessionTimeout;
    private final Runnable onPollTimeout;

    private final ManagedChannel channel;
    private final HeartbeatServiceGrpc.HeartbeatServiceBlockingStub stub;

    private final ScheduledExecutorService heartbeatExecutor =
        Executors.newSingleThreadScheduledExecutor(namedDaemon("heartbeat-thread"));
    private final ScheduledExecutorService pollTimeoutExecutor =
        Executors.newSingleThreadScheduledExecutor(namedDaemon("poll-timeout-monitor"));

    private final AtomicLong lastSuccessfulHeartbeatNanos = new AtomicLong();
    private final AtomicLong lastPollNanos = new AtomicLong();
    private final AtomicBoolean running = new AtomicBoolean(false);
    private final AtomicBoolean sessionTimedOut = new AtomicBoolean(false);
    private final AtomicBoolean pollTimedOut = new AtomicBoolean(false);

    private ScheduledFuture<?> heartbeatTask;
    // Reassigned on every self-reschedule; close() cancels the latest, and
    // pollTimeoutExecutor.shutdownNow() cancels anything scheduled in the
    // tiny race window between checks.
    private volatile ScheduledFuture<?> pollTimeoutTask;

    public HeartbeatClient(HeartbeatConfig config,
                           Runnable onSessionTimeout,
                           Runnable onPollTimeout) {
        this.config = config;
        this.onSessionTimeout = onSessionTimeout;
        this.onPollTimeout = onPollTimeout;
        this.channel = ManagedChannelBuilder
            .forAddress(config.getServerHost(), config.getServerPort())
            .usePlaintext()
            .build();
        this.stub = HeartbeatServiceGrpc.newBlockingStub(channel);
    }

    /** Starts the heartbeat thread and the poll-timeout-monitor thread. */
    public synchronized void start() {
        if (!running.compareAndSet(false, true)) {
            return;
        }
        LOGGER.info("Starting heartbeat client with " + config);

        long now = System.nanoTime();
        lastSuccessfulHeartbeatNanos.set(now);
        lastPollNanos.set(now);

        long intervalMs = config.getHeartbeatIntervalMs();
        heartbeatTask = heartbeatExecutor.scheduleAtFixedRate(
            this::tick, 0, intervalMs, TimeUnit.MILLISECONDS);

        // First check fires at the earliest possible deadline; subsequent
        // checks re-arm themselves from inside checkPollTimeout().
        scheduleNextPollCheck(config.getMaxPollIntervalMs());
    }

    private void scheduleNextPollCheck(long delayMs) {
        if (!running.get()) return;
        pollTimeoutTask = pollTimeoutExecutor.schedule(
            this::checkPollTimeout, delayMs, TimeUnit.MILLISECONDS);
    }

    /**
     * Called by the application thread to signal it is still making progress.
     * Equivalent to Kafka's {@code consumer.poll()} for liveness purposes.
     * Must be invoked at least once every {@code max.poll.interval.ms},
     * otherwise {@code onPollTimeout} will fire.
     */
    public void poll() {
        if (!running.get()) {
            return;
        }
        lastPollNanos.set(System.nanoTime());
        LOGGER.fine("poll() called by " + Thread.currentThread().getName());
    }

    /** Heartbeat-thread iteration: send a heartbeat, then check session timeout. */
    private void tick() {
        if (!running.get()) {
            return;
        }
        sendHeartbeat();
        checkSessionTimeout();
    }

    private void sendHeartbeat() {
        try {
            HeartbeatResponse response = stub
                .withDeadlineAfter(config.getHeartbeatIntervalMs(), TimeUnit.MILLISECONDS)
                .heartbeat(HeartbeatRequest.newBuilder()
                    .setClientId(config.getClientId())
                    .build());
            lastSuccessfulHeartbeatNanos.set(System.nanoTime());
            LOGGER.info("Heartbeat OK: \"" + response.getMessage()
                + "\" (serverTs=" + response.getServerTimestampMs() + ")");
        } catch (StatusRuntimeException e) {
            LOGGER.warning("Heartbeat RPC failed: " + e.getStatus());
        } catch (Exception e) {
            LOGGER.log(Level.WARNING, "Unexpected heartbeat error", e);
        }
    }

    private void checkSessionTimeout() {
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(
            System.nanoTime() - lastSuccessfulHeartbeatNanos.get());
        if (elapsedMs >= config.getSessionTimeoutMs()
                && sessionTimedOut.compareAndSet(false, true)) {
            LOGGER.severe(String.format(
                "Session timeout exceeded: %dms since last successful heartbeat "
                + "(session.timeout.ms=%d). Server is unresponsive — exiting.",
                elapsedMs, config.getSessionTimeoutMs()));
            running.set(false);
            fire(onSessionTimeout, "onSessionTimeout");
        }
    }

    /**
     * Poll-timeout-monitor iteration. Either fires the timeout or reschedules
     * itself for the next earliest possible deadline (lastPollNanos +
     * maxPollIntervalMs). Steady-state cost is one wakeup per
     * max.poll.interval.ms.
     */
    private void checkPollTimeout() {
        if (!running.get()) {
            return;
        }
        long maxMs = config.getMaxPollIntervalMs();
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(
            System.nanoTime() - lastPollNanos.get());
        if (elapsedMs >= maxMs && pollTimedOut.compareAndSet(false, true)) {
            LOGGER.severe(String.format(
                "Poll timeout exceeded: %dms since last poll() call "
                + "(max.poll.interval.ms=%d). Application is stuck — exiting.",
                elapsedMs, maxMs));
            running.set(false);
            fire(onPollTimeout, "onPollTimeout");
            return;
        }
        // Earliest moment we'd next breach the deadline.
        scheduleNextPollCheck(maxMs - elapsedMs);
    }

    private static void fire(Runnable callback, String name) {
        if (callback == null) return;
        try {
            callback.run();
        } catch (Throwable t) {
            LOGGER.log(Level.SEVERE, name + " callback threw", t);
        }
    }

    @Override
    public void close() throws InterruptedException {
        running.set(false);
        if (heartbeatTask != null) heartbeatTask.cancel(true);
        if (pollTimeoutTask != null) pollTimeoutTask.cancel(true);
        heartbeatExecutor.shutdownNow();
        pollTimeoutExecutor.shutdownNow();
        if (channel != null) {
            channel.shutdown().awaitTermination(2, TimeUnit.SECONDS);
        }
    }

    public boolean isRunning() {
        return running.get();
    }

    private static java.util.concurrent.ThreadFactory namedDaemon(String name) {
        return r -> {
            Thread t = new Thread(r, name);
            t.setDaemon(true);
            return t;
        };
    }
}
