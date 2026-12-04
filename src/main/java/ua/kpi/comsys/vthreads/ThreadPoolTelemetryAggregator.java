package ua.kpi.comsys.vthreads;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

public class ThreadPoolTelemetryAggregator implements ManagedTelemetryAggregator {

    private final ReplicaClient client;
    private final ThreadPoolExecutor executor;

    public ThreadPoolTelemetryAggregator(ReplicaClient client, int poolSize) {
        if (client == null) {
            throw new IllegalArgumentException("client cannot be null");
        }
        if (poolSize <= 0) {
            throw new IllegalArgumentException("poolSize must be greater than 0");
        }
        this.client = client;
        this.executor = new ThreadPoolExecutor(
                poolSize, poolSize, 0L, TimeUnit.MILLISECONDS, new LinkedBlockingQueue<>());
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