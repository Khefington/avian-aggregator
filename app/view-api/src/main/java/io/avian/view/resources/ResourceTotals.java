package io.avian.view.resources;

import io.avian.common.metrics.ResourceSample;
import io.avian.view.payload.ResourceSummary;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Adds up the services' CPU/memory samples into a summary; each machine is counted once. */
final class ResourceTotals {

  private ResourceTotals() {}

  static ResourceSummary of(long nowMs, List<ResourceSample> samples) {
    double cpu = 0;
    double cpuLimit = 0;
    boolean anyCpuLimit = false;
    long mem = 0;
    long memLimit = 0;
    boolean anyMemLimit = false;
    Map<String, ResourceSample> perNode = new LinkedHashMap<>();
    for (ResourceSample s : samples) {
      cpu += s.cpuCores();
      mem += s.memoryBytes();
      if (s.cpuLimitCores() != null) {
        cpuLimit += s.cpuLimitCores();
        anyCpuLimit = true;
      }
      if (s.memoryLimitBytes() != null) {
        memLimit += s.memoryLimitBytes();
        anyMemLimit = true;
      }
      // the newest sample from each machine
      perNode.merge(s.node(), s, (a, b) -> b.atMs() >= a.atMs() ? b : a);
    }
    double nodeBusy = 0;
    int nodeCores = 0;
    long nodeUsed = 0;
    long nodeTotal = 0;
    for (ResourceSample n : perNode.values()) {
      nodeBusy += n.nodeCpuBusyCores();
      nodeCores += n.nodeCores();
      nodeUsed += n.nodeMemoryUsedBytes();
      nodeTotal += n.nodeMemoryTotalBytes();
    }
    return new ResourceSummary(nowMs, round(cpu), anyCpuLimit ? round(cpuLimit) : null, mem,
        anyMemLimit ? memLimit : null, perNode.size(), round(nodeBusy), nodeCores, nodeUsed,
        nodeTotal, samples);
  }

  private static double round(double v) {
    return Math.round(v * 100) / 100.0;
  }
}
