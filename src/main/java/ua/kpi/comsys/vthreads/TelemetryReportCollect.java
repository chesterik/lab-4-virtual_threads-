package ua.kpi.comsys.vthreads;

import java.util.UUID;
import java.util.concurrent.TimeUnit;

final class TelemetryReportCollect {

    private TelemetryReportCollect() {
    }

    static TelemetryReport create(SensorQuery query, SensorPing ping, long startNanos) {
        long elapsedMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
        return new TelemetryReport("TRACE-IOT-" + UUID.randomUUID(), query, ping, elapsedMs);
    }
}