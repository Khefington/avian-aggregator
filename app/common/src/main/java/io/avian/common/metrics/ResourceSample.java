package io.avian.common.metrics;

/**
 * One instance of a service's CPU and memory use, plus its machine's totals, as sent to
 * avian.metrics every 2 seconds.
 *
 * @param service the kind of service: ingest, aggregator or view
 * @param instance which instance of the service
 * @param node the machine it runs on (its name in Swarm)
 * @param cpuCores cores this instance used over the last interval (2.0 means two cores fully busy)
 * @param cpuLimitCores the instance's CPU limit, or null if it has none
 * @param memoryBytes memory this instance uses (the container's, or the process's outside a
 *   container)
 * @param memoryLimitBytes the instance's memory limit, or null if it has none
 * @param nodeCpuBusyCores cores busy on the whole machine over the last interval, Kafka included
 * @param nodeCores the machine's number of cores
 * @param nodeMemoryUsedBytes memory in use on the machine (total minus available)
 * @param nodeMemoryTotalBytes the machine's total memory
 * @param atMs when the sample was taken (ms since 1970)
 */
public record ResourceSample(String service, String instance, String node, double cpuCores,
    Double cpuLimitCores, long memoryBytes, Long memoryLimitBytes, double nodeCpuBusyCores,
    int nodeCores, long nodeMemoryUsedBytes, long nodeMemoryTotalBytes, long atMs) {}
