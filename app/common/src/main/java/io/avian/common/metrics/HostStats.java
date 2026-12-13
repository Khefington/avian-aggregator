package io.avian.common.metrics;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * The whole machine's CPU and memory from {@code /proc}. Inside a container {@code /proc/stat} and
 * {@code /proc/meminfo} still describe the host, so these include Kafka and everything else on it.
 */
final class HostStats {
  private final Path proc;

  HostStats(Path proc) {
    this.proc = proc;
  }

  /** {busy, total} CPU time in clock ticks since boot, summed over all cores; null if unreadable. */
  long[] cpuTicks() {
    String stat = read("stat");
    if (stat == null) {
      return null;
    }
    String first = stat.substring(0, stat.indexOf('\n'));
    String[] f = first.trim().split("\\s+"); // cpu user nice system idle iowait irq softirq steal
    long total = 0;
    for (int i = 1; i < f.length && i <= 8; i++) {
      total += Long.parseLong(f[i]);
    }
    long idle = Long.parseLong(f[4]) + (f.length > 5 ? Long.parseLong(f[5]) : 0);
    return new long[] {total - idle, total};
  }

  /** The machine's cores (lines cpu0, cpu1...), or 1 if unreadable. */
  int cores() {
    String stat = read("stat");
    if (stat == null) {
      return 1;
    }
    int n = 0;
    for (String line : stat.split("\n")) {
      if (line.startsWith("cpu") && line.length() > 3 && Character.isDigit(line.charAt(3))) {
        n++;
      }
    }
    return Math.max(1, n);
  }

  /** {used, total} memory in bytes (used = total - available); null if unreadable. */
  long[] memory() {
    String info = read("meminfo");
    if (info == null) {
      return null;
    }
    long total = -1;
    long available = -1;
    for (String line : info.split("\n")) {
      if (line.startsWith("MemTotal:")) {
        total = kib(line);
      } else if (line.startsWith("MemAvailable:")) {
        available = kib(line);
      }
    }
    return total < 0 || available < 0 ? null : new long[] {total - available, total};
  }

  private static long kib(String line) {
    return Long.parseLong(line.replaceAll("[^0-9]", "")) * 1024;
  }

  private String read(String file) {
    try {
      return Files.readString(proc.resolve(file));
    } catch (IOException | RuntimeException e) {
      return null;
    }
  }
}
