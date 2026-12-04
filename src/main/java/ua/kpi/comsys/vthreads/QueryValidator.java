package ua.kpi.comsys.vthreads;

import java.util.Set;
import java.util.regex.Pattern;

final class QueryValidator {

    private static final Pattern DEVICE_ID = Pattern.compile("DEV-[A-Z0-9]{4,8}");
    private static final Set<String> METRIC_TYPES = Set.of("TEMPERATURE", "HUMIDITY", "PRESSURE", "VOLTAGE");

    private QueryValidator() {
    }

    static void validate(SensorQuery query) {
        if (query == null) {
            throw new IllegalArgumentException("query cannot be null");
        }
        if (query.deviceId() == null || !DEVICE_ID.matcher(query.deviceId()).matches()) {
            throw new IllegalArgumentException("deviceId must match DEV-[A-Z0-9]{4,8}");
        }
        if (query.metricType() == null || !METRIC_TYPES.contains(query.metricType())) {
            throw new IllegalArgumentException(
                    "metricType must be one of TEMPERATURE, HUMIDITY, PRESSURE, VOLTAGE");
        }
    }
}