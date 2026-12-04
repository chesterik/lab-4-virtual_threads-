package ua.kpi.comsys.vthreads;

public interface ManagedTelemetryAggregator extends NetworkTelemetryAggregator, AutoCloseable {

    @Override
    void close();
}