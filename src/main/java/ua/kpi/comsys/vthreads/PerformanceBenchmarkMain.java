package ua.kpi.comsys.vthreads;

import java.lang.management.ManagementFactory;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Supplier;

public class PerformanceBenchmarkMain {

    private static final int DEFAULT_WARMUP_REQUESTS = 1_000;
    private static final int DEFAULT_REQUESTS = 10_000;
    private static final int DEFAULT_POOL_SIZE = 100;
    private static final SensorQuery QUERY = new SensorQuery("DEV-IOT01", "TEMPERATURE");

    public record BenchmarkResult(
            String name,
            int requests,
            long totalMs,
            double throughput,
            long p50,
            long p95,
            long p99,
            int peakThreads,
            long heapMb) {}

    public static void main(String[] args) throws Exception {
        int requests = args.length > 0 ? Integer.parseInt(args[0]) : DEFAULT_REQUESTS;
        int warmup = args.length > 1 ? Integer.parseInt(args[1]) : DEFAULT_WARMUP_REQUESTS;
        int poolSize = args.length > 2 ? Integer.parseInt(args[2]) : DEFAULT_POOL_SIZE;

        ReplicaClient client = new SimulatedReplicaClient();
        List<BenchmarkResult> results = new ArrayList<>();
        results.add(run("ThreadPool", () -> new ThreadPoolTelemetryAggregator(client, poolSize), warmup, requests));
        results.add(run("CompletableFuture", () -> new CompletableFutureTelemetryAggregator(client, poolSize), warmup, requests));
        results.add(run("VirtualThreads", () -> new VirtualThreadTelemetryAggregator(client), warmup, requests));

        printReport(results, poolSize);
    }

    private static BenchmarkResult run(
            String name, Supplier<ManagedTelemetryAggregator> factory, int warmup, int requests)
            throws InterruptedException, ExecutionException {
        try (ManagedTelemetryAggregator aggregator = factory.get()) {
            System.out.printf("[%s] warm-up: %d requests%n", name, warmup);
            executeLoad(aggregator, warmup);

            System.gc();
            ThreadMXBean threads = ManagementFactory.getThreadMXBean();
            threads.resetPeakThreadCount();

            System.out.printf("[%s] execution: %d requests%n", name, requests);
            long start = System.nanoTime();
            long[] latencies = executeLoad(aggregator, requests);
            long totalMs = Math.max(1, (System.nanoTime() - start) / 1_000_000);

            int peakThreads = threads.getPeakThreadCount();
            Runtime runtime = Runtime.getRuntime();
            long heapMb = (runtime.totalMemory() - runtime.freeMemory()) / (1024 * 1024);

            Arrays.sort(latencies);
            return new BenchmarkResult(
                    name,
                    requests,
                    totalMs,
                    requests * 1000.0 / totalMs,
                    percentile(latencies, 0.50),
                    percentile(latencies, 0.95),
                    percentile(latencies, 0.99),
                    peakThreads,
                    heapMb);
        } finally {
            System.gc();
        }
    }

    private static long[] executeLoad(NetworkTelemetryAggregator aggregator, int requests)
            throws InterruptedException, ExecutionException {
        long[] latencies = new long[requests];
        try (ExecutorService clients = Executors.newVirtualThreadPerTaskExecutor()) {
            List<Future<?>> futures = new ArrayList<>(requests);
            for (int i = 0; i < requests; i++) {
                int index = i;
                futures.add(clients.submit(() -> {
                    long start = System.nanoTime();
                    aggregator.fetchFastestMetric(QUERY);
                    latencies[index] = (System.nanoTime() - start) / 1_000_000;
                }));
            }
            for (Future<?> future : futures) {
                future.get();
            }
        }
        return latencies;
    }

    private static long percentile(long[] sorted, double percentile) {
        int index = (int) Math.ceil(percentile * sorted.length) - 1;
        return sorted[Math.max(0, index)];
    }

    private static void printReport(List<BenchmarkResult> results, int poolSize) {
        System.out.printf("%nBenchmark report (pool size = %d)%n", poolSize);
        System.out.printf("%-18s %9s %12s %8s %8s %8s %13s %9s%n",
                "Approach", "Total ms", "Throughput", "p50 ms", "p95 ms", "p99 ms", "Peak threads", "Heap MB");
        for (BenchmarkResult r : results) {
            System.out.printf("%-18s %9d %9.1f /s %8d %8d %8d %13d %9d%n",
                    r.name(), r.totalMs(), r.throughput(), r.p50(), r.p95(), r.p99(), r.peakThreads(), r.heapMb());
        }
        results.stream()
                .max(Comparator.comparingDouble(BenchmarkResult::throughput))
                .ifPresent(best -> System.out.printf(
                        "%nHighest throughput: %s (%.1f ops/sec)%n", best.name(), best.throughput()));
    }
}