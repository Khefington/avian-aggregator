package io.avian.common.metrics;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * A container's CPU and memory from its cgroup, the same numbers {@code docker stats} shows.
 * Handles cgroup v2 (RHEL 9) and v1 (RHEL 8's default). Inside a container, {@code /sys/fs/cgroup}
 * is the container's own cgroup. Any value that can't be read is null.
 */
final class CgroupStats {
  private static final long V1_NO_LIMIT = Long.MAX_VALUE / 2; // v1 reports ~2^63 for "none"

  private final Path root;
  private final boolean v2;

  CgroupStats(Path root) {
    this.root = root;
    this.v2 = Files.exists(root.resolve("cgroup.controllers"));
  }

  Long memoryBytes() {
    return v2 ? readLong("memory.current") : readLong("memory/memory.usage_in_bytes");
  }

  Long memoryLimitBytes() {
    Long limit = v2 ? readLong("memory.max") : readLong("memory/memory.limit_in_bytes");
    return limit == null || limit >= V1_NO_LIMIT ? null : limit;
  }

  /** CPU time used since the container started, in nanoseconds. */
  Long cpuUsageNanos() {
    if (!v2) {
      return readLong("cpuacct/cpuacct.usage");
    }
    String stat = read("cpu.stat");
    if (stat == null) {
      return null;
    }
    for (String line : stat.split("\n")) {
      if (line.startsWith("usage_usec ")) {
        return Long.parseLong(line.substring(11).trim()) * 1000;
      }
    }
    return null;
  }

  /** The CPU limit in cores (1.5 = one and a half), or null if there is none. */
  Double cpuLimitCores() {
    if (v2) {
      String max = read("cpu.max"); // "150000 100000", or "max 100000"
      if (max == null || max.startsWith("max")) {
        return null;
      }
      String[] q = max.trim().split("\\s+");
      return Long.parseLong(q[0]) / (double) Long.parseLong(q[1]);
    }
    Long quota = readLong("cpu/cpu.cfs_quota_us");
    Long period = readLong("cpu/cpu.cfs_period_us");
    return quota == null || period == null || quota <= 0 ? null : quota / (double) period;
  }

  private Long readLong(String file) {
    String s = read(file);
    if (s == null || s.isBlank() || s.trim().equals("max")) {
      return null;
    }
    try {
      return Long.parseLong(s.trim());
    } catch (NumberFormatException e) {
      return null;
    }
  }

  private String read(String file) {
    try {
      return Files.readString(root.resolve(file));
    } catch (IOException | RuntimeException e) {
      return null;
    }
  }
}
