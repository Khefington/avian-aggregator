package io.avian.common.metrics;

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Takes {@link ResourceSample}s: CPU as cores used since the previous sample, memory as it is now.
 * In a container the figures are the container's (cgroup); outside one (the dev cluster) they are
 * this process's own CPU time and resident memory.
 */
public final class ResourceSampler {
  private final String service;
  private final String instance;
  private final String node;
  private final CgroupStats cgroup;
  private final HostStats host;
  private final boolean inContainer;
  private long lastWallNanos;
  private long lastCpuNanos = -1;
  private long[] lastHostTicks;

  public ResourceSampler(String service, String instance, String node) {
    this(service, instance, node, Path.of("/sys/fs/cgroup"), Path.of("/proc"),
        Files.exists(Path.of("/.dockerenv")));
  }

  ResourceSampler(String service, String instance, String node, Path cgroupRoot, Path proc,
      boolean inContainer) {
    this.service = service;
    this.instance = instance;
    this.node = node;
    this.cgroup = new CgroupStats(cgroupRoot);
    this.host = new HostStats(proc);
    this.inContainer = inContainer;
  }

  public ResourceSample sample() {
    long wall = System.nanoTime();
    Long cpuNow = inContainer ? cgroup.cpuUsageNanos() : null;
    if (cpuNow == null) {
      cpuNow = processCpuNanos();
    }
    double cores = lastCpuNanos < 0 || wall == lastWallNanos ? 0
        : Math.max(0, (cpuNow - lastCpuNanos) / (double) (wall - lastWallNanos));
    long[] ticks = host.cpuTicks();
    double nodeBusy = 0;
    int nodeCores = host.cores();
    if (ticks != null && lastHostTicks != null && ticks[1] > lastHostTicks[1]) {
      nodeBusy = nodeCores * (ticks[0] - lastHostTicks[0]) / (double) (ticks[1] - lastHostTicks[1]);
    }
    lastWallNanos = wall;
    lastCpuNanos = cpuNow;
    lastHostTicks = ticks;
    Long mem = inContainer ? cgroup.memoryBytes() : null;
    long[] hostMem = host.memory();
    return new ResourceSample(service, instance, node, round(cores),
        inContainer ? cgroup.cpuLimitCores() : null, mem != null ? mem : residentBytes(),
        inContainer ? cgroup.memoryLimitBytes() : null, round(nodeBusy), nodeCores,
        hostMem == null ? 0 : hostMem[0], hostMem == null ? 0 : hostMem[1],
        System.currentTimeMillis());
  }

  private static long processCpuNanos() {
    var os = ManagementFactory.getOperatingSystemMXBean();
    if (os instanceof com.sun.management.OperatingSystemMXBean sun) {
      return Math.max(0, sun.getProcessCpuTime());
    }
    return 0;
  }

  /** This process's resident memory (VmRSS), or the JVM's committed memory if /proc is missing. */
  private static long residentBytes() {
    try {
      for (String line : Files.readAllLines(Path.of("/proc/self/status"))) {
        if (line.startsWith("VmRSS:")) {
          return Long.parseLong(line.replaceAll("[^0-9]", "")) * 1024;
        }
      }
    } catch (Exception e) {
      // fall through
    }
    Runtime rt = Runtime.getRuntime();
    return rt.totalMemory();
  }

  private static double round(double v) {
    return Math.round(v * 1000) / 1000.0;
  }
}
