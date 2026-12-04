package ua.kpi.comsys.vthreads;

@FunctionalInterface
public interface ReplicaClient {

    SensorPing ping(String replicaNode, SensorQuery query) throws InterruptedException;
}