package ua.kpi.comsys.vthreads;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;
import java.util.function.Function;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

@Timeout(30)
class NetworkTelemetryAggregatorTest {

    private static final SensorQuery QUERY = new SensorQuery("DEV-IOT01", "TEMPERATURE");

    private static final List<Function<ReplicaClient, ManagedTelemetryAggregator>> FACTORIES = List.of(
            client -> new ThreadPoolTelemetryAggregator(client, 6),
            client -> new CompletableFutureTelemetryAggregator(client, 6),
            VirtualThreadTelemetryAggregator::new);

    private static void forEachAggregator(ReplicaClient client, Consumer<NetworkTelemetryAggregator> check) {
        for (Function<ReplicaClient, ManagedTelemetryAggregator> factory : FACTORIES) {
            try (ManagedTelemetryAggregator aggregator = factory.apply(client)) {
                check.accept(aggregator);
            }
        }
    }

    @Test
    void returnsReportForValidQuery() {
        forEachAggregator(new SimulatedReplicaClient(1, 5), aggregator -> {
            TelemetryReport report = aggregator.fetchFastestMetric(QUERY);

            assertTrue(report.traceId().startsWith("TRACE-IOT-"));
            assertEquals(QUERY, report.query());
            assertEquals("DEV-IOT01", report.fastestPing().deviceId());
            assertTrue(Replicas.NAMES.contains(report.fastestPing().replicaNode()));
            assertTrue(report.fastestPing().metricValue() >= -40 && report.fastestPing().metricValue() <= 85);
            assertTrue(report.totalLatencyMs() >= 0);
        });
    }

    @Test
    void returnsFastestReplicaAndInterruptsSlowOnes() throws InterruptedException {
        for (Function<ReplicaClient, ManagedTelemetryAggregator> factory : FACTORIES) {
            CountDownLatch interrupted = new CountDownLatch(1);
            ReplicaClient client = (replica, query) -> {
                try {
                    Thread.sleep("Replica-B".equals(replica) ? 200 : 10_000);
                } catch (InterruptedException e) {
                    interrupted.countDown();
                    throw e;
                }
                return new SensorPing(query.deviceId(), replica, 21.5, Instant.now());
            };

            try (ManagedTelemetryAggregator aggregator = factory.apply(client)) {
                TelemetryReport report = aggregator.fetchFastestMetric(QUERY);

                assertEquals("Replica-B", report.fastestPing().replicaNode());
                assertTrue(report.totalLatencyMs() < 5_000);
                assertTrue(interrupted.await(5, TimeUnit.SECONDS));
            }
        }
    }

    @Test
    void rejectsInvalidQueries() {
        List<SensorQuery> invalid = Arrays.asList(
                null,
                new SensorQuery(null, "TEMPERATURE"),
                new SensorQuery("DEV-AB", "TEMPERATURE"),
                new SensorQuery("DEV-TOOLONG123", "TEMPERATURE"),
                new SensorQuery("dev-IOT01", "TEMPERATURE"),
                new SensorQuery("DEV-IOT-01", "TEMPERATURE"),
                new SensorQuery("IOT01", "TEMPERATURE"),
                new SensorQuery("DEV-IOT01", null),
                new SensorQuery("DEV-IOT01", "LIGHT"),
                new SensorQuery("DEV-IOT01", "temperature"));

        forEachAggregator(new SimulatedReplicaClient(1, 5), aggregator -> {
            for (SensorQuery query : invalid) {
                assertThrows(IllegalArgumentException.class, () -> aggregator.fetchFastestMetric(query));
            }
        });
    }

    @Test
    void acceptsBoundaryDeviceIdsAndAllMetricTypes() {
        for (String deviceId : List.of("DEV-ABCD", "DEV-IOT01", "DEV-SENSOR99", "DEV-ABCD1234")) {
            for (String type : List.of("TEMPERATURE", "HUMIDITY", "PRESSURE", "VOLTAGE")) {
                assertDoesNotThrow(() -> QueryValidator.validate(new SensorQuery(deviceId, type)));
            }
        }
    }

    @Test
    void wrapsReplicaFailuresIntoIllegalStateException() {
        ReplicaClient failing = (replica, query) -> {
            throw new RuntimeException("boom");
        };

        forEachAggregator(failing, aggregator ->
                assertThrows(IllegalStateException.class, () -> aggregator.fetchFastestMetric(QUERY)));
    }

    @Test
    void simulatedClientGeneratesValuesWithinMetricRanges() throws InterruptedException {
        SimulatedReplicaClient client = new SimulatedReplicaClient(0, 0);
        String[] types = {"TEMPERATURE", "HUMIDITY", "PRESSURE", "VOLTAGE"};
        double[][] ranges = {{-40, 85}, {0, 100}, {900, 1100}, {3, 24}};

        for (int i = 0; i < types.length; i++) {
            for (int sample = 0; sample < 50; sample++) {
                SensorPing ping = client.ping("Replica-A", new SensorQuery("DEV-IOT01", types[i]));
                assertTrue(ping.metricValue() >= ranges[i][0] && ping.metricValue() <= ranges[i][1]);
            }
        }
    }

    @Test
    void simulatedClientRejectsInvalidDelayRangeAndUnknownMetric() {
        assertThrows(IllegalArgumentException.class, () -> new SimulatedReplicaClient(-1, 5));
        assertThrows(IllegalArgumentException.class, () -> new SimulatedReplicaClient(10, 5));
        assertThrows(IllegalArgumentException.class, () ->
                new SimulatedReplicaClient(0, 0).ping("Replica-A", new SensorQuery("DEV-IOT01", "LIGHT")));
    }

    @Test
    void constructorsRejectInvalidArguments() {
        ReplicaClient client = new SimulatedReplicaClient(1, 5);

        assertThrows(IllegalArgumentException.class, () -> new ThreadPoolTelemetryAggregator(null, 4));
        assertThrows(IllegalArgumentException.class, () -> new ThreadPoolTelemetryAggregator(client, 0));
        assertThrows(IllegalArgumentException.class, () -> new CompletableFutureTelemetryAggregator(null, 4));
        assertThrows(IllegalArgumentException.class, () -> new CompletableFutureTelemetryAggregator(client, 0));
        assertThrows(IllegalArgumentException.class, () -> new VirtualThreadTelemetryAggregator(null));
    }
}