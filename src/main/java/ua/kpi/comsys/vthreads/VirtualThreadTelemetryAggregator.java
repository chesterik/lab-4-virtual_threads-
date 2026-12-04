package ua.kpi.comsys.vthreads;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;

public class VirtualThreadTelemetryAggregator implements ManagedTelemetryAggregator {

    private final ReplicaClient client;
    private final ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();

    public VirtualThreadTelemetryAggregator(ReplicaClient client) {
        if (client == null) {
            throw new IllegalArgumentException("client cannot be null");
        }
        this.client = client;
    }

    @Override
    public TelemetryReport fetchFastestMetric(SensorQuery query) {
        QueryValidator.validate(query);
        long start = System.nanoTime();
        try {
            SensorPing ping = executor.invokeAny(Replicas.tasks(client, query));
            return TelemetryReportCollect.create(query, ping, start);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for replicas", e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("All replicas failed", e.getCause());
        }
    }

    @Override
    public void close() {
        executor.close();
    }
}