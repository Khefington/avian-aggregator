package io.avian.view.payload;

import io.avian.common.metrics.ResourceSample;
import java.util.List;

/**
 * CPU and memory for the top bar: the app's services added up, and the machines they run on added
 * up (each machine once, Kafka included). Samples more than a few seconds old are left out, so a
 * stopped service drops out of the totals.
 *
 * @param appCpuLimitCores the services' CPU limits added up, or null if none has one
 * @param appMemoryLimitBytes the services' memory limits added up, or null if none has one
 * @param services the latest sample from each instance of each service
 */
public record ResourceSummary(long atMs, double appCpuCores, Double appCpuLimitCores,
    long appMemoryBytes, Long appMemoryLimitBytes, int nodes, double nodeCpuBusyCores,
    int nodeCores, long nodeMemoryUsedBytes, long nodeMemoryTotalBytes,
    List<ResourceSample> services) {}
