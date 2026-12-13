package io.avian.common.metrics;

/**
 * One service instance's CPU and memory, and its machine's totals, as published on
 * {@code avian.metrics} every couple of seconds.
 *
 * @param service the kind of service: ingest, aggregator, view
 * @param instance which replica
 * @param node the machine it runs on (the Swarm node's hostname)
 * @param cpuCores cores this container used over the last interval (2.0 = two cores busy)
 * @param cpuLimitCores the container's CPU limit, or null if it has none
 * @param memoryBytes memory the container uses (cgroup {@code memory.current}), or the process's
 *     resident memory outside a container
 * @param memoryLimitBytes the container's memory limit, or null if it has none
 * @param nodeCpuBusyCores cores busy on the whole machine over the last interval (Kafka included)
 * @param nodeCores the machine's cores
 * @param nodeMemoryUsedBytes memory in use on the machine (total minus available)
 * @param nodeMemoryTotalBytes the machine's memory
 */
public record ResourceSample(String service, String instance, String node, double cpuCores,
    Double cpuLimitCores, long memoryBytes, Long memoryLimitBytes, double nodeCpuBusyCores,
    int nodeCores, long nodeMemoryUsedBytes, long nodeMemoryTotalBytes, long atMs) {}
