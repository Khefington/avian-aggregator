import { useEffect, useMemo, useState } from "react";
import type { CellAggregate } from "../data/aggregate";
// globeStyle doesn't load Cesium, so the panel can use it without downloading the globe.
import { TRACK_COLORS, TRACKED_SPECIES, ZONE_STYLE } from "../globe/globeStyle";
import type { Detail, Layers } from "../globe/globeTypes";
import { ZONE_LABELS, zoneCounts, type Zone, type ZoneKind } from "../data/zones";

const fmt = new Intl.NumberFormat();

/** What the globe last reported, shown at the bottom of the panel. */
export interface GlobeStatus {
  renderer: { webgl: boolean; renderer: string; software: boolean };
  profile: "low" | "full" | "cpu";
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
  /** False on the 2D map: the layers belong to the globe. */
  globeOpen: boolean;
  onOpenGlobe: () => void;
}

const DETAILS: { id: Detail; label: string; title: string }[] = [
  { id: "auto", label: "Auto", title: "WebGL, low detail on software WebGL, full on a GPU" },
  { id: "low", label: "Low", title: "WebGL, for browsers without a GPU (software WebGL)" },
  { id: "full", label: "Full", title: "WebGL, every hexagon" },
  { id: "cpu", label: "CPU only", title: "No WebGL at all: drawn by the CPU on a 2D canvas" },
];

/**
 * The globe's layer switches, live sightings per zone, the track colors, and how the globe is
 * drawn.
 */
export function LayersPanel({ zones, hexes, layers, setLayers, detail, setDetail, status, globeOpen,
  onOpenGlobe }: Props) {
  // Counting sightings per zone means checking every hexagon against every zone, so do it at most
  // every 2 seconds.
  const [counts, setCounts] = useState<number[]>([]);
  useEffect(() => {
    const id = window.setTimeout(() => setCounts(zoneCounts(zones, hexes)), counts.length ? 2000 : 0);
    return () => window.clearTimeout(id);
  }, [zones, hexes]); // eslint-disable-line react-hooks/exhaustive-deps

  const byKind = useMemo(() => {
    const m = new Map<ZoneKind, { id: string; name: string; count: number }[]>();
    zones.forEach((z, i) => {
      const list = m.get(z.properties.kind) ?? [];
      list.push({ id: z.properties.id, name: z.properties.name, count: counts[i] ?? 0 });
      m.set(z.properties.kind, list);
    });
    return m;
  }, [zones, counts]);

  const toggle = (k: keyof Layers) => setLayers({ ...layers, [k]: !layers[k] });

  return (
    <section className="panel layers-panel" aria-label="Globe layers">
      <h2>Globe layers</h2>
      {!globeOpen && (
        <p className="sub">These layers are drawn on the 3D globe.{" "}
          <button className="link" onClick={onOpenGlobe}>Open the globe</button></p>
      )}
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
            <span className="swatch" style={{ background: ZONE_STYLE[k].fill }} />
            {ZONE_LABELS[k]}
          </label>
          {layers[k] && !(byKind.get(k) ?? []).length && <p className="zone-none">None yet</p>}
          {layers[k] && (
            <ol className="zone-list">
              {(byKind.get(k) ?? []).map((z) => (
                <li key={z.id}><span>{z.name}</span><span className="num">{fmt.format(z.count)}</span></li>
              ))}
            </ol>
          )}
        </div>
      ))}
      <p className="hint-text">Numbers are sightings inside each zone right now (by hexagon center).
        Zones are fictional: the scenario player publishes them as data, and a Clear removes them.</p>

      <h2>Rendering</h2>
      <div className="segmented full" role="group" aria-label="Globe detail">
        {DETAILS.map((d) => (
          <button key={d.id} aria-pressed={detail === d.id} onClick={() => setDetail(d.id)}
            title={d.title}>{d.label}</button>
        ))}
      </div>
      {status && (
        <p className="sub renderer-line">
          {status.profile === "cpu" ? "CPU, no WebGL" : status.renderer.software ? "Software WebGL"
            : "GPU"}{status.profile === "cpu" ? "" : ` · ${status.profile} detail`} ·{" "}
          {fmt.format(status.hexes)} hexagons · {fmt.format(status.tracks)} tracks
          {status.lastFrameMs !== null && <> · last frame {Math.round(status.lastFrameMs)} ms</>}
          <br /><small title="Renderer">{status.renderer.renderer}</small>
        </p>
      )}
    </section>
  );
}
