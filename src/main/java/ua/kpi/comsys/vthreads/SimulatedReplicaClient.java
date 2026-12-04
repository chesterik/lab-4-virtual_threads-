package ua.kpi.comsys.vthreads;

import java.time.Instant;
import java.util.concurrent.ThreadLocalRandom;

public class SimulatedReplicaClient implements ReplicaClient {

    private final long minDelayMs;
    private final long maxDelayMs;

    public SimulatedReplicaClient() {
        this(100, 600);
    }

    public SimulatedReplicaClient(long minDelayMs, long maxDelayMs) {
        if (minDelayMs < 0 || maxDelayMs < minDelayMs) {
            throw new IllegalArgumentException("Invalid delay range");
        }
        this.minDelayMs = minDelayMs;
        this.maxDelayMs = maxDelayMs;
    }

    @Override
    public SensorPing ping(String replicaNode, SensorQuery query) throws InterruptedException {
        Thread.sleep(ThreadLocalRandom.current().nextLong(minDelayMs, maxDelayMs + 1));
        return new SensorPing(query.deviceId(), replicaNode, randomValue(query.metricType()), Instant.now());
    }

    private static double randomValue(String metricType) {
        ThreadLocalRandom random = ThreadLocalRandom.current();
        return switch (metricType) {
            case "TEMPERATURE" -> random.nextDouble(-40.0, 85.0);
            case "HUMIDITY" -> random.nextDouble(0.0, 100.0);
            case "PRESSURE" -> random.nextDouble(900.0, 1100.0);
            case "VOLTAGE" -> random.nextDouble(3.0, 24.0);
            default -> throw new IllegalArgumentException("Unsupported metricType: " + metricType);
        };
    }
}