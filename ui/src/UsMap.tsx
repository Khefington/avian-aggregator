import { memo, useCallback, useMemo, useRef, useState } from "react";
import { geoAlbers, geoPath, type GeoProjection } from "d3-geo";
import { feature, merge, mesh } from "topojson-client";
import type { GeometryCollection, Topology } from "topojson-specification";
import type { Feature, FeatureCollection, Geometry } from "geojson";
import { cellToBoundary } from "h3-js";
// Public-domain US Census boundaries, bundled into the build: no tile server, works offline.
import usTopology from "us-atlas/states-10m.json";
import type { Metric } from "./types";
import { radarColor, type RadarStep } from "./radar";

const WIDTH = 960;
const HEIGHT = 600;
// FIPS codes outside the continental US: Alaska, Hawaii, Puerto Rico and territories.
const NOT_CONTINENTAL = new Set(["02", "15", "60", "66", "69", "72", "78"]);

const topo = usTopology as unknown as Topology<{ states: GeometryCollection }>;
const lower48 = {
  ...topo.objects.states,
  geometries: topo.objects.states.geometries.filter((g) => !NOT_CONTINENTAL.has(String(g.id))),
};
const statesFc = feature(topo, lower48) as unknown as FeatureCollection<Geometry>;
const outline = merge(topo, lower48.geometries as never) as Geometry;
const borders = mesh(topo, lower48 as never, (a, b) => a !== b) as Geometry;

const projection: GeoProjection = geoAlbers().fitExtent([[8, 8], [WIDTH - 8, HEIGHT - 8]], statesFc);
const path = geoPath(projection);
const statesPath = path(statesFc) ?? "";
const outlinePath = path(outline as unknown as Feature) ?? "";
const bordersPath = path(borders as unknown as Feature) ?? "";

/** Hexagon outlines are expensive to project; each cell is projected once and cached. */
const hexCache = new Map<string, string>();
function hexPath(cell: string): string {
  let d = hexCache.get(cell);
  if (d === undefined) {
    const pts = cellToBoundary(cell).map(([lat, lng]) => projection([lng, lat]));
    d = pts.every(Boolean)
      ? "M" + pts.map((p) => `${p![0].toFixed(1)},${p![1].toFixed(1)}`).join("L") + "Z"
      : "";
    hexCache.set(cell, d);
  }
  return d;
}

export interface CellAggregate {
  cell: string;
  value: number;
  sightings: number;
  birds: number;
  /** Birds counted since the last Clear: the numerator of birds per hour. */
  effortBirds: number;
  /** Observer effort in this hexagon (all species). */
  minutes: number;
  checklists: number;
  top: { species: string; value: number }[];
}

/**
 * One hexagon. Memoized on (cell, fill): when a diff arrives, only hexagons whose color step
 * changed touch the DOM. Elements are never reordered (callers keep a stable order), so the
 * browser updates a fill attribute instead of removing and re-inserting nodes.
 */
const Hex = memo(function Hex({ cell, fill }: { cell: string; fill: string }) {
  return <path d={hexPath(cell)} fill={fill} className="hex" data-cell={cell} />;
});

interface Props {
  cells: CellAggregate[];
  metric: Metric;
  steps: RadarStep[];
  speciesLabel: string;
}

const fmt = new Intl.NumberFormat();
const fmt1 = new Intl.NumberFormat(undefined, { maximumFractionDigits: 1 });
const count = (n: number, one: string, many: string) => `${fmt.format(n)} ${n === 1 ? one : many}`;
const hours = (minutes: number) => `${fmt1.format(minutes / 60)} h`;

export function UsMap({ cells, metric, steps, speciesLabel }: Props) {
  const [hover, setHover] = useState<
    { cell: string; x: number; y: number; flipX: boolean; flipY: boolean } | null>(null);
  const wrapRef = useRef<HTMLDivElement>(null);

  const byCell = useMemo(() => new Map(cells.map((c) => [c.cell, c])), [cells]);

  // One handler for the whole layer (event delegation), so hexagons don't need per-render closures.
  const onMove = useCallback((e: React.MouseEvent<SVGGElement>) => {
    const cell = (e.target as Element).getAttribute("data-cell");
    const r = wrapRef.current?.getBoundingClientRect();
    if (!cell || !r) return;
    const x = e.clientX - r.left;
    const y = e.clientY - r.top;
    setHover({ cell, x, y, flipX: x > r.width - 290, flipY: y > r.height - 220 });
  }, []);

  const hovered = hover ? byCell.get(hover.cell) : undefined;

  return (
    <div className="map-wrap" ref={wrapRef}>
      <svg viewBox={`0 0 ${WIDTH} ${HEIGHT}`} role="img"
        aria-label={`Heat map of ${metric} for ${speciesLabel} across the continental United States`}>
        <defs>
          <clipPath id="land"><path d={outlinePath} /></clipPath>
        </defs>
        <path d={statesPath} className="state" />
        <g clipPath="url(#land)" onMouseMove={onMove} onMouseLeave={() => setHover(null)}>
          {cells.map((c) => <Hex key={c.cell} cell={c.cell} fill={radarColor(steps, c.value)} />)}
        </g>
        <path d={bordersPath} className="border" />
        <path d={outlinePath} className="outline" />
        {hovered && <path d={hexPath(hovered.cell)} className="hex-hover" pointerEvents="none" />}
      </svg>

      {hover && hovered && (
        <div className="tooltip" style={{
          left: hover.flipX ? undefined : hover.x + 14,
          right: hover.flipX ? `calc(100% - ${hover.x - 14}px)` : undefined,
          top: hover.flipY ? undefined : hover.y + 14,
          bottom: hover.flipY ? `calc(100% - ${hover.y - 14}px)` : undefined,
        }}>
          <div className="tt-title">
            {metric === "sightings" ? count(hovered.value, "sighting", "sightings")
              : metric === "birds" ? count(hovered.value, "bird", "birds")
              : `${fmt1.format(hovered.value)} birds per hour`}
          </div>
          <div className="tt-sub">
            {metric === "perHour"
              ? `${count(hovered.birds, "bird", "birds")} in ${hours(hovered.minutes)} of looking`
              : metric === "sightings" ? count(hovered.birds, "bird", "birds")
              : count(hovered.sightings, "sighting", "sightings")}
            {hovered.checklists > 0 && metric !== "perHour" &&
              ` · ${hours(hovered.minutes)} of looking`}
          </div>
          {hovered.top.length > 1 && (
            <ul>
              {hovered.top.map((t) => (
                <li key={t.species}><span>{t.species}</span><b>{fmt1.format(t.value)}</b></li>
              ))}
            </ul>
          )}
          <div className="tt-cell">H3 {hovered.cell}</div>
        </div>
      )}

      <div className="legend" aria-label="Color legend">
        <span className="legend-title">
          {metric === "birds" ? "Birds per hexagon" : metric === "perHour"
            ? "Birds per hour of looking" : "Sightings per hexagon"}
        </span>
        <div className="legend-steps">
          {steps.map((s) => (
            <div key={s.min} className="legend-step">
              <span className="swatch" style={{ background: s.color }} />
              <span className="legend-tick">{fmt1.format(s.min)}+</span>
            </div>
          ))}
        </div>
      </div>
      {cells.length === 0 && (
        <div className="empty">
          {metric === "perHour" ? "No hexagons with enough observer effort yet" : "No sightings reported yet"}
        </div>
      )}
    </div>
  );
}
