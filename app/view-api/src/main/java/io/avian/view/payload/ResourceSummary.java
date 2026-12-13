package io.avian.view.payload;

import io.avian.common.metrics.ResourceSample;
import java.util.List;

/**
 * CPU and memory for the top bar: the app services summed, and the machines they run on summed
 * (each machine once, Kafka included). Samples older than a few seconds are left out, so a stopped
 * service drops out of the totals.
 *
 * @param appCpuLimitCores the services' CPU limits summed, or null if none has one
 * @param appMemoryLimitBytes the services' memory limits summed, or null if none has one
 * @param services the latest sample of each service instance
 */
public record ResourceSummary(long atMs, double appCpuCores, Double appCpuLimitCores,
    long appMemoryBytes, Long appMemoryLimitBytes, int nodes, double nodeCpuBusyCores,
    int nodeCores, long nodeMemoryUsedBytes, long nodeMemoryTotalBytes,
    List<ResourceSample> services) {}
