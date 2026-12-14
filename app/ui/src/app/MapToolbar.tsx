import type { SpeciesTotal } from "../data/aggregate";
import type { Metric } from "../data/types";
import { fmt } from "./format";

const METRICS: { id: Metric; label: string }[] = [
  { id: "sightings", label: "Sightings" },
  { id: "birds", label: "Birds" },
  { id: "perHour", label: "Birds / hour" },
];

interface Props {
  metric: Metric;
  onMetric: (m: Metric) => void;
  species: string | null;
  onSpecies: (s: string | null) => void;
  speciesTotals: SpeciesTotal[];
  view3d: boolean;
  onView3d: (on: boolean) => void;
  hexCount: number;
  expanded: boolean;
  onExpand: (on: boolean) => void;
}

/**
 * The bar above the map: what to color by, the species filter, 2D or 3D, how many hexagons are
 * drawn, and Expand.
 */
export function MapToolbar({ metric, onMetric, species, onSpecies, speciesTotals, view3d, onView3d,
  hexCount, expanded, onExpand }: Props) {
  return (
    <div className="toolbar">
      <div className="segmented" role="group" aria-label="Metric">
        {METRICS.map((m) => (
          <button key={m.id} aria-pressed={metric === m.id} onClick={() => onMetric(m.id)}>
            {m.label}
          </button>
        ))}
      </div>
      <label className="select">
        <span>Species</span>
        <select value={species ?? ""} onChange={(e) => onSpecies(e.target.value || null)}>
          <option value="">All species</option>
          {speciesTotals.map((s) => <option key={s.name} value={s.name}>{s.name}</option>)}
        </select>
      </label>
      <div className="segmented" role="group" aria-label="Map view">
        <button aria-pressed={!view3d} onClick={() => onView3d(false)}>2D</button>
        <button aria-pressed={view3d} onClick={() => onView3d(true)}>3D globe</button>
      </div>
      <span className="hint">{fmt.format(hexCount)} hexagons</span>
      <button className="ghost expand" aria-pressed={expanded} onClick={() => onExpand(!expanded)}
        title={expanded ? "Back to the normal layout (Esc)" : "Fill the window with the map"}>
        {expanded ? "Exit full view" : "Expand"}
      </button>
    </div>
  );
}
