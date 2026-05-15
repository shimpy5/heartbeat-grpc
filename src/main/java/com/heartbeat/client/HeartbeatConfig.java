package com.heartbeat.client;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Properties;
import java.util.UUID;

/**
 * Loads heartbeat client configuration. Resolution order:
 *   1. -D system properties (highest precedence)
 *   2. Properties file passed on the command line
 *   3. Bundled classpath resource: /heartbeat.properties
 *   4. Built-in defaults
 */
public final class HeartbeatConfig {

    public static final String SERVER_HOST = "server.host";
    public static final String SERVER_PORT = "server.port";
    public static final String CLIENT_ID = "client.id";
    public static final String SESSION_TIMEOUT_MS = "session.timeout.ms";
    public static final String HEARTBEAT_INTERVAL_MS = "heartbeat.interval.ms";
    public static final String MAX_POLL_INTERVAL_MS = "max.poll.interval.ms";

    private static final String[] KEYS = {
        SERVER_HOST, SERVER_PORT, CLIENT_ID,
        SESSION_TIMEOUT_MS, HEARTBEAT_INTERVAL_MS, MAX_POLL_INTERVAL_MS
    };

    private final String serverHost;
    private final int serverPort;
    private final String clientId;
    private final long sessionTimeoutMs;
    private final long heartbeatIntervalMs;
    private final long maxPollIntervalMs;

    private HeartbeatConfig(Properties props) {
        this.serverHost = props.getProperty(SERVER_HOST, "localhost");
        this.serverPort = Integer.parseInt(props.getProperty(SERVER_PORT, "50051"));
        this.clientId = props.getProperty(CLIENT_ID, "client-" + UUID.randomUUID());
        this.sessionTimeoutMs = Long.parseLong(props.getProperty(SESSION_TIMEOUT_MS, "45000"));
        this.heartbeatIntervalMs = Long.parseLong(props.getProperty(HEARTBEAT_INTERVAL_MS, "3000"));
        this.maxPollIntervalMs = Long.parseLong(props.getProperty(MAX_POLL_INTERVAL_MS, "300000"));
        validate();
    }

    private void validate() {
        if (heartbeatIntervalMs <= 0) {
            throw new IllegalArgumentException(HEARTBEAT_INTERVAL_MS + " must be > 0");
        }
        if (sessionTimeoutMs <= heartbeatIntervalMs) {
            throw new IllegalArgumentException(
                SESSION_TIMEOUT_MS + " (" + sessionTimeoutMs + ") must be greater than "
                + HEARTBEAT_INTERVAL_MS + " (" + heartbeatIntervalMs + ")");
        }
        if (maxPollIntervalMs <= 0) {
            throw new IllegalArgumentException(MAX_POLL_INTERVAL_MS + " must be > 0");
        }
        if (serverPort <= 0 || serverPort > 65535) {
            throw new IllegalArgumentException(SERVER_PORT + " must be between 1 and 65535");
        }
    }

    public static HeartbeatConfig load(String optionalPath) throws IOException {
        Properties props = new Properties();

        // 3. classpath default
        try (InputStream is = HeartbeatConfig.class.getResourceAsStream("/heartbeat.properties")) {
            if (is != null) {
                props.load(is);
            }
        }

        // 2. external file (overrides classpath)
        if (optionalPath != null) {
            try (InputStream is = Files.newInputStream(Paths.get(optionalPath))) {
                props.load(is);
            }
        }

        // 1. -D overrides win
        for (String key : KEYS) {
            String sysVal = System.getProperty(key);
            if (sysVal != null) {
                props.setProperty(key, sysVal);
            }
        }

        return new HeartbeatConfig(props);
    }

    public String getServerHost() { return serverHost; }
    public int getServerPort() { return serverPort; }
    public String getClientId() { return clientId; }
    public long getSessionTimeoutMs() { return sessionTimeoutMs; }
    public long getHeartbeatIntervalMs() { return heartbeatIntervalMs; }
    public long getMaxPollIntervalMs() { return maxPollIntervalMs; }

    @Override
    public String toString() {
        return "HeartbeatConfig{"
            + "server=" + serverHost + ":" + serverPort
            + ", clientId='" + clientId + '\''
            + ", sessionTimeoutMs=" + sessionTimeoutMs
            + ", heartbeatIntervalMs=" + heartbeatIntervalMs
            + ", maxPollIntervalMs=" + maxPollIntervalMs
            + '}';
    }
}
