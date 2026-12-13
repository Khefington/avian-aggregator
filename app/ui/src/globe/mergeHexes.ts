import { cellToParent, getResolution } from "h3-js";
import type { CellAggregate } from "../data/aggregate";
import type { Metric } from "../data/types";
import { MIN_EFFORT_MINUTES } from "../data/types";

/** Merges resolution-4 hexagons into their parents for the low profile. */
export function mergeHexes(hexes: CellAggregate[], res: number, metric: Metric): CellAggregate[] {
  if (!hexes.length || getResolution(hexes[0].cell) <= res) return hexes;
  const m = new Map<string, CellAggregate>();
  for (const h of hexes) {
    const p = cellToParent(h.cell, res);
    const a = m.get(p) ?? { cell: p, value: 0, sightings: 0, birds: 0, effortBirds: 0, minutes: 0,
      checklists: 0, top: [] };
    a.sightings += h.sightings;
    a.birds += h.birds;
    a.effortBirds += h.effortBirds;
    a.minutes += h.minutes;
    a.checklists += h.checklists;
    m.set(p, a);
  }
  // A parent covers 7 children's area: color it by density per child-sized area, so a merged map
  // reads on the same scale as the full one instead of looking 7x hotter.
  const area = 7 ** (getResolution(hexes[0].cell) - res);
  const out: CellAggregate[] = [];
  for (const a of m.values()) {
    if (metric === "perHour") {
      if (a.minutes < MIN_EFFORT_MINUTES) continue;
      a.value = a.effortBirds / (a.minutes / 60);
    } else {
      a.value = (metric === "sightings" ? a.sightings : a.birds) / area;
    }
    out.push(a);
  }
  return out;
}
