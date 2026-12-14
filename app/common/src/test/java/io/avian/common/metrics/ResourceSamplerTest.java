package io.avian.common.metrics;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests the CPU and memory readings against made-up Linux files for both container layouts. */
class ResourceSamplerTest {
  @TempDir
  Path dir;

  @Test
  void readsCgroupV2LikeDockerStats() throws IOException {
    Path cg = dir.resolve("cg");
    write(cg, "cgroup.controllers", "cpu memory");
    write(cg, "memory.current", "314572800\n");
    write(cg, "memory.max", "805306368\n");
    write(cg, "cpu.stat", "usage_usec 2500000\nuser_usec 2000000\n");
    write(cg, "cpu.max", "150000 100000\n");
    CgroupStats s = new CgroupStats(cg);
    assertThat(s.memoryBytes()).isEqualTo(314_572_800L);
    assertThat(s.memoryLimitBytes()).isEqualTo(805_306_368L);
    assertThat(s.cpuUsageNanos()).isEqualTo(2_500_000_000L);
    assertThat(s.cpuLimitCores()).isEqualTo(1.5);
    write(cg, "memory.max", "max\n");
    write(cg, "cpu.max", "max 100000\n");
    assertThat(s.memoryLimitBytes()).isNull();
    assertThat(s.cpuLimitCores()).isNull();
  }

  @Test
  void readsCgroupV1AsOnRhel8() throws IOException {
    Path cg = dir.resolve("cg1");
    write(cg, "memory/memory.usage_in_bytes", "104857600\n");
    // Linux's way of writing "no limit"
    write(cg, "memory/memory.limit_in_bytes", "9223372036854771712\n");
    write(cg, "cpuacct/cpuacct.usage", "7000000000\n");
    write(cg, "cpu/cpu.cfs_quota_us", "-1\n");
    write(cg, "cpu/cpu.cfs_period_us", "100000\n");
    CgroupStats s = new CgroupStats(cg);
    assertThat(s.memoryBytes()).isEqualTo(104_857_600L);
    assertThat(s.memoryLimitBytes()).isNull();
    assertThat(s.cpuUsageNanos()).isEqualTo(7_000_000_000L);
    assertThat(s.cpuLimitCores()).isNull();
    write(cg, "cpu/cpu.cfs_quota_us", "50000\n");
    assertThat(s.cpuLimitCores()).isEqualTo(0.5);
  }

  @Test
  void hostTotalsComeFromProc() throws IOException {
    Path proc = dir.resolve("proc");
    write(proc, "stat", "cpu  600 0 400 3000 0 0 0 0 0 0\ncpu0 300 0 200 1500 0 0 0 0\n"
        + "cpu1 300 0 200 1500 0 0 0 0\nintr 1\n");
    write(proc, "meminfo", "MemTotal:       16000000 kB\nMemFree:  1 kB\n"
        + "MemAvailable:   10000000 kB\n");
    HostStats h = new HostStats(proc);
    assertThat(h.cores()).isEqualTo(2);
    assertThat(h.cpuTicks()).containsExactly(1000, 4000);
    assertThat(h.memory()).containsExactly(6_000_000L * 1024, 16_000_000L * 1024);
  }

  @Test
  void aSampleReportsTheMachineAndThisProcessOutsideAContainer() throws IOException {
    Path proc = dir.resolve("proc2");
    write(proc, "stat", "cpu  100 0 100 800 0 0 0 0\ncpu0 100 0 100 800 0 0 0 0\n");
    write(proc, "meminfo", "MemTotal: 2000 kB\nMemAvailable: 500 kB\n");
    ResourceSampler sampler = new ResourceSampler("view", "1", "node1", dir.resolve("none"), proc,
        false);
    sampler.sample();
    write(proc, "stat", "cpu  200 0 200 1000 0 0 0 0\ncpu0 200 0 200 1000 0 0 0 0\n");
    ResourceSample s = sampler.sample();
    assertThat(s.nodeCpuBusyCores()).isEqualTo(0.5); // 200 of 400 time slices busy on one core
    assertThat(s.nodeMemoryUsedBytes()).isEqualTo(1500L * 1024);
    assertThat(s.memoryBytes()).isPositive();       // this test program's own memory
    assertThat(s.cpuLimitCores()).isNull();
  }

  private static void write(Path root, String file, String content) throws IOException {
    Path p = root.resolve(file);
    Files.createDirectories(p.getParent());
    Files.writeString(p, content);
  }
}
