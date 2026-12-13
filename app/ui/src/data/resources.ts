/** Mirrors io.avian.common.metrics.ResourceSample: one service instance and its machine. */
export interface ResourceSample {
  service: string;
  instance: string;
  node: string;
  cpuCores: number;
  cpuLimitCores: number | null;
  memoryBytes: number;
  memoryLimitBytes: number | null;
  nodeCpuBusyCores: number;
  nodeCores: number;
  nodeMemoryUsedBytes: number;
  nodeMemoryTotalBytes: number;
  atMs: number;
}

/** Mirrors the view's ResourceSummary: app services summed, and their machines summed. */
export interface ResourceSummary {
  atMs: number;
  appCpuCores: number;
  appCpuLimitCores: number | null;
  appMemoryBytes: number;
  appMemoryLimitBytes: number | null;
  nodes: number;
  nodeCpuBusyCores: number;
  nodeCores: number;
  nodeMemoryUsedBytes: number;
  nodeMemoryTotalBytes: number;
  services: ResourceSample[];
}

/** Bytes as "1.4 GB" / "312 MB". */
export function formatBytes(b: number): string {
  if (b >= 1e9) return `${(b / 1e9).toFixed(1)} GB`;
  return `${Math.round(b / 1e6)} MB`;
}
