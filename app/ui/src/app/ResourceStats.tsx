import { formatBytes, type ResourceSummary } from "../data/resources";
import { fmt1 } from "./format";

/**
 * CPU and memory in the top bar: the app's services, and the machines they run on (Kafka included).
 */
export function ResourceStats({ r }: { r: ResourceSummary | null }) {
  if (!r || !r.services.length) {
    return (
      <>
        <div title="CPU of the app services (waiting for their first report)"><dt>CPU</dt><dd>–</dd></div>
        <div title="Memory of the app services (waiting for their first report)"><dt>Memory</dt><dd>–</dd></div>
      </>
    );
  }
  const nodePct = r.nodeCores ? Math.round((r.nodeCpuBusyCores / r.nodeCores) * 100) : 0;
  const detail = r.services.map((s) => `${s.service} ${s.instance} on ${s.node}: `
    + `${fmt1.format(s.cpuCores)} cores, ${formatBytes(s.memoryBytes)}`).join("\n");
  const machines = r.nodes === 1 ? "machine" : `${r.nodes} machines`;
  return (
    <>
      <div title={`CPU used by the app services, in cores\n${detail}`}>
        <dt>CPU</dt>
        <dd>{fmt1.format(r.appCpuCores)}<small> cores</small></dd>
        <small className="stat-sub">
          {r.appCpuLimitCores ? `of ${fmt1.format(r.appCpuLimitCores)} · ` : ""}{machines} {nodePct}%
        </small>
      </div>
      <div title={`Memory used by the app services\n${detail}`}>
        <dt>Memory</dt>
        <dd>{formatBytes(r.appMemoryBytes)}</dd>
        <small className="stat-sub">
          {r.appMemoryLimitBytes ? `of ${formatBytes(r.appMemoryLimitBytes)} · ` : ""}
          {machines} {formatBytes(r.nodeMemoryUsedBytes)} of {formatBytes(r.nodeMemoryTotalBytes)}
        </small>
      </div>
    </>
  );
}
