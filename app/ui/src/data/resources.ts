/**
 * One instance of a service's CPU and memory, and its machine's (same as ResourceSample on the
 * server).
 */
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

/**
 * The services' CPU and memory added up, and their machines' (same as ResourceSummary on the
 * server).
 */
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

/** A number of bytes in readable form, like "1.4 GB" or "312 MB". */
export function formatBytes(b: number): string {
  if (b >= 1e9) return `${(b / 1e9).toFixed(1)} GB`;
  return `${Math.round(b / 1e6)} MB`;
}
