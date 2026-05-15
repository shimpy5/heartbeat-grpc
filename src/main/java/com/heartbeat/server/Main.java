package com.heartbeat.server;

import java.util.logging.Logger;

/**
 * Server entry point. Usage:
 *   java -cp heartbeat-client.jar com.heartbeat.server.Main [port]
 *
 * Port can also be set with -Dserver.port=50051.
 */
public final class Main {

    private static final Logger LOGGER = Logger.getLogger(Main.class.getName());

    private Main() {}

    public static void main(String[] args) throws Exception {
        int port = 50051;
        String portProp = System.getProperty("server.port");
        if (portProp != null) {
            port = Integer.parseInt(portProp);
        } else if (args.length > 0) {
            port = Integer.parseInt(args[0]);
        }

        HeartbeatServer server = new HeartbeatServer(port);
        server.start();
        LOGGER.info("Heartbeat server running. Press Ctrl-C to stop.");
        server.blockUntilShutdown();
    }
}
