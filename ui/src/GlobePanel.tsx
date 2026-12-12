import { useEffect, useMemo, useState } from "react";
import type { CellAggregate } from "./UsMap";
import type { Detail, Layers } from "./globe/Globe";
import { ZONE_LABELS, zoneCounts, type Zone, type ZoneKind } from "./zones";

const fmt = new Intl.NumberFormat();

// Kept in sync with Globe.tsx without importing it (that would pull Cesium into the main bundle).
const TRACK_COLORS = ["#3987e5", "#d95926", "#199e70", "#c98500", "#d55181", "#008300",
  "#9085e9", "#e66767"];
const TRACKED_SPECIES = ["Sandhill Crane", "Mallard", "Common Loon", "Snowy Egret",
  "Bald Eagle", "Red-tailed Hawk", "American Robin", "Painted Bunting"];
const ZONE_SWATCH: Record<ZoneKind, string> = { flyway: "#9db8e8", hpai: "#e34948", sanctuary: "#1baf7a" };

export interface GlobeStatus {
  renderer: { webgl: boolean; renderer: string; software: boolean };
  profile: "low" | "full";
  hexes: number;
  tracks: number;
  lastFrameMs: number | null;
}

interface Props {
  zones: Zone[];
  hexes: CellAggregate[];
  layers: Layers;
  setLayers: (l: Layers) => void;
  detail: Detail;
  setDetail: (d: Detail) => void;
  status: GlobeStatus | null;
}

/** Layer switches, live sightings per zone, the track legend and what the renderer is doing. */
export function GlobePanel({ zones, hexes, layers, setLayers, detail, setDetail, status }: Props) {
  // Zone counts are point-in-polygon per hexagon: recompute at most every 2 s.
  const [counts, setCounts] = useState<number[]>([]);
  useEffect(() => {
    const id = window.setTimeout(() => setCounts(zoneCounts(zones, hexes)), counts.length ? 2000 : 0);
    return () => window.clearTimeout(id);
  }, [zones, hexes]); // eslint-disable-line react-hooks/exhaustive-deps

  const byKind = useMemo(() => {
    const m = new Map<ZoneKind, { name: string; count: number }[]>();
    zones.forEach((z, i) => {
      const list = m.get(z.properties.kind) ?? [];
      list.push({ name: z.properties.name, count: counts[i] ?? 0 });
      m.set(z.properties.kind, list);
    });
    return m;
  }, [zones, counts]);

  const toggle = (k: keyof Layers) => setLayers({ ...layers, [k]: !layers[k] });

  return (
    <section className="globe-panel">
      <h2>Globe layers</h2>
      <div className="layer-toggles">
        <label className="check"><input type="checkbox" checked={layers.hexes} onChange={() => toggle("hexes")} />Hexagons</label>
        <label className="check"><input type="checkbox" checked={layers.tracks} onChange={() => toggle("tracks")} />Tagged-bird tracks</label>
      </div>
      {layers.tracks && (
        <ul className="legend">
          {TRACKED_SPECIES.map((s, i) => (
            <li key={s}><span className="swatch line" style={{ background: TRACK_COLORS[i] }} />{s}</li>
          ))}
        </ul>
      )}

      {(Object.keys(ZONE_LABELS) as ZoneKind[]).map((k) => (
        <div key={k} className="zone-group">
          <label className="check">
            <input type="checkbox" checked={layers[k]} onChange={() => toggle(k)} />
            <span className="swatch" style={{ background: ZONE_SWATCH[k] }} />
            {ZONE_LABELS[k]}
          </label>
          {layers[k] && (
            <ol className="zone-list">
              {(byKind.get(k) ?? []).map((z) => (
                <li key={z.name}><span>{z.name}</span><span className="num">{fmt.format(z.count)}</span></li>
              ))}
            </ol>
          )}
        </div>
      ))}
      <p className="hint-text">Numbers are sightings inside each zone right now (by hexagon center).
        Zones are fictional, from <code>/api/zones</code>; replace them with your own GeoJSON.</p>

      <h2>Rendering</h2>
      <div className="segmented full" role="group" aria-label="Globe detail">
        {(["auto", "low", "full"] as Detail[]).map((d) => (
          <button key={d} aria-pressed={detail === d} onClick={() => setDetail(d)}
            title={d === "low" ? "For browsers without a GPU (software WebGL)" : undefined}>
            {d === "auto" ? "Auto" : d === "low" ? "Low" : "Full"}
          </button>
        ))}
      </div>
      {status && (
        <p className="sub renderer-line">
          {status.renderer.software ? "Software WebGL" : "GPU"} · {status.profile} detail ·{" "}
          {fmt.format(status.hexes)} hexagons · {fmt.format(status.tracks)} tracks
          {status.lastFrameMs !== null && <> · last frame {Math.round(status.lastFrameMs)} ms</>}
          <br /><small title="WebGL renderer">{status.renderer.renderer}</small>
        </p>
      )}
    </section>
  );
}
