package ua.kpi.comsys.vthreads;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.FutureTask;

public class CompletableFutureTelemetryAggregator implements ManagedTelemetryAggregator {

    private final ReplicaClient client;
    private final ExecutorService executor;

    public CompletableFutureTelemetryAggregator(ReplicaClient client, int poolSize) {
        if (client == null) {
            throw new IllegalArgumentException("client cannot be null");
        }
        if (poolSize <= 0) {
            throw new IllegalArgumentException("poolSize must be greater than 0");
        }
        this.client = client;
        this.executor = Executors.newFixedThreadPool(poolSize);
    }

    @Override
    public TelemetryReport fetchFastestMetric(SensorQuery query) {
        QueryValidator.validate(query);
        long start = System.nanoTime();

        List<CompletableFuture<SensorPing>> futures = Replicas.NAMES.stream()
                .map(replica -> pingAsync(replica, query))
                .toList();

        CompletableFuture<SensorPing> fastest = CompletableFuture
                .anyOf(futures.toArray(new CompletableFuture<?>[0]))
                .thenApply(SensorPing.class::cast);

        try {
            return TelemetryReportCollect.create(query, fastest.join(), start);
        } catch (CompletionException e) {
            throw new IllegalStateException("Replica request failed", e.getCause());
        } finally {
            futures.forEach(future -> future.cancel(true));
        }
    }

    private CompletableFuture<SensorPing> pingAsync(String replica, SensorQuery query) {
        FutureTask<SensorPing> task = new FutureTask<>(() -> client.ping(replica, query));
        CompletableFuture<SensorPing> future = CompletableFuture.supplyAsync(() -> {
            task.run();
            try {
                return task.get();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new CompletionException(e);
            } catch (ExecutionException e) {
                throw new CompletionException(e.getCause());
            }
        }, executor);
        future.whenComplete((ping, error) -> {
            if (future.isCancelled()) {
                task.cancel(true);
            }
        });
        return future;
    }

    @Override
    public void close() {
        executor.close();
    }
}