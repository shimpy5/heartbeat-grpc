package com.heartbeat.client;

import java.util.concurrent.TimeUnit;
import java.util.logging.Logger;

/**
 * Entry point. Usage:
 *   java -jar heartbeat-client.jar [path/to/heartbeat.properties]
 *
 * Any value can also be overridden with -D, e.g.:
 *   java -Dserver.host=broker -Dheartbeat.interval.ms=2000 -jar heartbeat-client.jar
 *
 * The main loop here mimics a Kafka consumer: it calls client.poll() inside a
 * loop. If the loop ever stops calling poll() within max.poll.interval.ms
 * (e.g. because of a deadlock or a long-running task), the client's
 * onPollTimeout callback fires.
 */
public final class Main {

    private static final Logger LOGGER = Logger.getLogger(Main.class.getName());

    /** How often the demo loop calls poll(). Must be < max.poll.interval.ms. */
    private static final long DEMO_POLL_INTERVAL_MS = 5_000;

    private Main() {}

    public static void main(String[] args) throws Exception {
        String configPath = args.length > 0 ? args[0] : null;
        HeartbeatConfig config = HeartbeatConfig.load(configPath);

        HeartbeatClient client = new HeartbeatClient(
            config,
            () -> {
                LOGGER.severe("Session timeout callback fired — exiting with code 1");
                System.exit(1);
            },
            () -> {
                LOGGER.severe("Poll timeout callback fired — exiting with code 2");
                System.exit(2);
            });

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            LOGGER.info("Shutdown hook: closing client");
            try {
                client.close();
            } catch (Exception e) {
                LOGGER.warning("Error during shutdown: " + e.getMessage());
            }
        }, "shutdown-hook"));

        client.start();
        LOGGER.info("Heartbeat client running (clientId=" + config.getClientId()
            + "). Press Ctrl-C to stop.");

        // Application loop: must call client.poll() within max.poll.interval.ms.
        while (client.isRunning()) {
            client.poll();
            // doWork(); // <-- a real app would process work here.
            TimeUnit.MILLISECONDS.sleep(DEMO_POLL_INTERVAL_MS);
        }
    }
}
