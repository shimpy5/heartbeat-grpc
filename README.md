# heartbeat-grpc

A gRPC heartbeat client and server that detects unresponsive servers using session timeouts, inspired by Kafka's consumer group protocol.

## How It Works

The client sends periodic `Heartbeat` RPCs to the server and tracks two independent liveness conditions:

- **Session timeout** (`session.timeout.ms`) — If no successful heartbeat response arrives within this window, the server is considered dead. A dedicated heartbeat thread sends RPCs every `heartbeat.interval.ms` and checks the deadline after each attempt.
- **Poll timeout** (`max.poll.interval.ms`) — The application thread must call `poll()` within this interval to prove it is still making progress. A separate monitor thread detects stuck application loops independently of RPC behavior.

## Configuration

| Property | Default | Description |
|---|---|---|
| `server.host` | `localhost` | Server hostname |
| `server.port` | `50051` | Server port |
| `client.id` | auto-generated | Client identifier for logging |
| `session.timeout.ms` | `45000` | Max time without a successful heartbeat before the server is considered dead |
| `heartbeat.interval.ms` | `3000` | How often the client sends heartbeat RPCs |
| `max.poll.interval.ms` | `300000` | Max time between application `poll()` calls |

Configuration is resolved in order of precedence: system properties (`-D`) > external properties file > classpath `heartbeat.properties` > defaults.

## Building

```bash
mvn clean install
```

## Running

Start the server:
```bash
mvn exec:java -Dexec.mainClass="com.heartbeat.server.Main"
```

Start the client:
```bash
mvn exec:java -Dexec.mainClass="com.heartbeat.client.Main"
```

Or pass a custom properties file:
```bash
mvn exec:java -Dexec.mainClass="com.heartbeat.client.Main" -Dexec.args="/path/to/heartbeat.properties"
```
