import { useCallback, useMemo, useRef, useState } from "react";
import type { CellAggregate } from "../data/aggregate";
import type { Metric } from "../data/types";
import { Hex } from "./Hex";
import { hexName } from "./hexName";
import { WIDTH, HEIGHT, statesPath, outlinePath, bordersPath, hexPath } from "./projection";
import { radarColor, type RadarStep } from "./radar";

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

/**
 * The 2D map of the lower 48 states, with hexagons colored by the chosen measure and a tooltip on
 * hover.
 */
export function UsMap({ cells, metric, steps, speciesLabel }: Props) {
  const [hover, setHover] = useState<
    { cell: string; x: number; y: number; flipX: boolean; flipY: boolean } | null>(null);
  const wrapRef = useRef<HTMLDivElement>(null);

  const byCell = useMemo(() => new Map(cells.map((c) => [c.cell, c])), [cells]);

  // One mouse handler for the whole layer, so each hexagon doesn't need its own.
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
          <div className="tt-name">Hexagon {hexName(hovered.cell)}</div>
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
