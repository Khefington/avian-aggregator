import { useEffect, useRef, useState } from "react";
import type { ResourceSummary } from "./resources";
import { keyOf, type CellCount, type Diff, type EffortCount, type Pipeline, type ResetStatus,
  type Snapshot, type Totals, type Track, type ZoneRecord } from "./types";

export type Connection = "connecting" | "live" | "reconnecting";

/** Everything the page shows live, kept up to date from the stream. */
export interface LiveState {
  cells: Map<string, CellCount>;
  effort: Map<string, EffortCount>;
  /** Tagged birds' tracks, by tag id. */
  tracks: Map<string, Track>;
  /** Goes up only when tracks change, so the globe only redraws them then. */
  tracksVersion: number;
  /** Zones the scenario player published, by zone id. A Clear removes them all. */
  zones: Map<string, ZoneRecord>;
  zonesVersion: number;
  /** CPU and memory of the services and their machines (null until the first reading). */
  resources: ResourceSummary | null;
  totals: Totals;
  reset: ResetStatus;
  connection: Connection;
  /** Counting rate and backlog, worked out on the server (null until the first reading). */
  pipeline: Pipeline | null;
  /** How many times this tab's stream dropped and came back since the page loaded. */
  reconnects: number;
  version: number;
}

const EMPTY_TOTALS: Totals = { sightings: 0, birds: 0, keys: 0, checklists: 0, minutes: 0 };
const NO_RESET: ResetStatus = { resetId: 0, partitionsReset: 0, partitionCount: 0, complete: true };

/**
 * Connects to the live stream (/api/stream). The server sends the whole map first, then changes
 * with full values. The browser reconnects by itself, and every reconnect starts with the whole map
 * again, so the page never has to repair anything.
 */
export function useLiveState(): LiveState {
  const cellsRef = useRef(new Map<string, CellCount>());
  const effortRef = useRef(new Map<string, EffortCount>());
  const tracksRef = useRef(new Map<string, Track>());
  const zonesRef = useRef(new Map<string, ZoneRecord>());
  const dropped = useRef(false);
  const [state, setState] = useState<LiveState>({
    cells: cellsRef.current,
    effort: effortRef.current,
    tracks: tracksRef.current,
    tracksVersion: 0,
    zones: zonesRef.current,
    zonesVersion: 0,
    resources: null,
    totals: EMPTY_TOTALS,
    reset: NO_RESET,
    connection: "connecting",
    pipeline: null,
    reconnects: 0,
    version: 0,
  });

  useEffect(() => {
    const es = new EventSource("/api/stream");

    const publish = (totals: Totals, raw: ResetStatus, tracksChanged: boolean,
      zonesChanged: boolean) => {
      const reset = { ...raw, complete: raw.resetId === 0 || raw.partitionsReset >= raw.partitionCount };
      setState((prev) => ({
        ...prev,
        cells: cellsRef.current,
        effort: effortRef.current,
        tracks: tracksRef.current,
        tracksVersion: prev.tracksVersion + (tracksChanged ? 1 : 0),
        zones: zonesRef.current,
        zonesVersion: prev.zonesVersion + (zonesChanged ? 1 : 0),
        totals,
        reset,
        connection: "live",
        version: prev.version + 1,
      }));
    };

    es.addEventListener("snapshot", (e) => {
      const snap = JSON.parse((e as MessageEvent).data) as Snapshot;
      const cells = new Map<string, CellCount>();
      for (const c of snap.cells) cells.set(keyOf(c), c);
      const effort = new Map<string, EffortCount>();
      for (const x of snap.effort ?? []) effort.set(x.cell, x);
      cellsRef.current = cells;
      effortRef.current = effort;
      tracksRef.current = new Map((snap.tracks ?? []).map((t) => [t.tagId, t]));
      zonesRef.current = new Map((snap.zones ?? []).map((z) => [z.zoneId, z]));
      if (dropped.current) {
        dropped.current = false;
        setState((prev) => ({ ...prev, reconnects: prev.reconnects + 1 }));
      }
      publish(snap.totals, snap.reset, true, true);
    });

    es.addEventListener("diff", (e) => {
      const diff = JSON.parse((e as MessageEvent).data) as Diff;
      if (diff.upserts.length || diff.deletes.length) {
        const next = new Map(cellsRef.current);
        for (const c of diff.upserts) next.set(keyOf(c), c);
        for (const k of diff.deletes) next.delete(k);
        cellsRef.current = next;
      }
      if (diff.effortUpserts?.length || diff.effortDeletes?.length) {
        const next = new Map(effortRef.current);
        for (const x of diff.effortUpserts) next.set(x.cell, x);
        for (const k of diff.effortDeletes) next.delete(k);
        effortRef.current = next;
      }
      const tracksChanged = !!(diff.trackUpserts?.length || diff.trackDeletes?.length);
      if (tracksChanged) {
        const next = new Map(tracksRef.current);
        for (const t of diff.trackUpserts ?? []) next.set(t.tagId, t);
        for (const k of diff.trackDeletes ?? []) next.delete(k);
        tracksRef.current = next;
      }
      const zonesChanged = !!(diff.zoneUpserts?.length || diff.zoneDeletes?.length);
      if (zonesChanged) {
        const next = new Map(zonesRef.current);
        for (const z of diff.zoneUpserts ?? []) next.set(z.zoneId, z);
        for (const k of diff.zoneDeletes ?? []) next.delete(k);
        zonesRef.current = next;
      }
      publish(diff.totals, diff.reset, tracksChanged, zonesChanged);
    });

    es.addEventListener("pipeline", (e) => {
      const pipeline = JSON.parse((e as MessageEvent).data) as Pipeline;
      setState((prev) => ({ ...prev, pipeline }));
    });

    es.addEventListener("resources", (e) => {
      const resources = JSON.parse((e as MessageEvent).data) as ResourceSummary;
      setState((prev) => ({ ...prev, resources }));
    });

    es.onerror = () => {
      dropped.current = true;
      setState((prev) => ({ ...prev, connection: "reconnecting" }));
    };
    return () => es.close();
  }, []);

  return state;
}

/** Clears the map for everyone, except the listed species (none listed: clear everything). */
export async function requestReset(retainSpecies: string[] = []): Promise<number> {
  const res = await fetch("/api/reset", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ retainSpecies }),
  });
  if (!res.ok) throw new Error(`Reset failed: HTTP ${res.status}`);
  const body = (await res.json()) as { resetId: number };
  return body.resetId;
}
