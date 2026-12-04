package ua.kpi.comsys.vthreads;

import java.util.List;
import java.util.concurrent.Callable;

final class Replicas {

    static final List<String> NAMES = List.of("Replica-A", "Replica-B", "Replica-C");

    private Replicas() {
    }

    static List<Callable<SensorPing>> tasks(ReplicaClient client, SensorQuery query) {
        return NAMES.stream()
                .<Callable<SensorPing>>map(replica -> () -> client.ping(replica, query))
                .toList();
    }
}