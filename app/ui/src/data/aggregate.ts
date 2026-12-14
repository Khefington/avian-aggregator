import { birdsForEffort, MIN_EFFORT_MINUTES, type CellCount, type EffortCount,
  type Metric } from "./types";

/** One hexagon's totals for the map: all species, or just the one the map is showing. */
export interface CellAggregate {
  cell: string;
  value: number;
  sightings: number;
  birds: number;
  /** Birds counted since the last Clear: what "birds per hour" divides. */
  effortBirds: number;
  /** Minutes of looking for birds in this hexagon (all species). */
  minutes: number;
  checklists: number;
  top: { species: string; value: number }[];
}

/**
 * One species' totals across the whole country, for the ranked list; value is in the chosen
 * measure.
 */
export interface SpeciesTotal {
  name: string;
  sightings: number;
  birds: number;
  value: number;
}

/** Totals per species for the ranked list, highest first. */
export function speciesTotalsOf(cells: Iterable<CellCount>, metric: Metric,
  totalHours: number): SpeciesTotal[] {
  const m = new Map<string, { sightings: number; birds: number; effortBirds: number }>();
  for (const c of cells) {
    const t = m.get(c.species) ?? { sightings: 0, birds: 0, effortBirds: 0 };
    t.sightings += c.sightings;
    t.birds += c.birds;
    t.effortBirds += birdsForEffort(c);
    m.set(c.species, t);
  }
  return [...m.entries()]
    .map(([name, t]) => ({
      name, sightings: t.sightings, birds: t.birds,
      value: metric === "perHour" ? (totalHours > 0 ? t.effortBirds / totalHours : 0) : t[metric],
    }))
    .sort((a, b) => b.value - a.value || a.name.localeCompare(b.name));
}

/** The value of each hexagon for the map, for one species or all of them added up. */
export function hexesOf(cells: Iterable<CellCount>, effort: Map<string, EffortCount>,
  metric: Metric, species: string | null): CellAggregate[] {
  const m = new Map<string, CellAggregate>();
  for (const c of cells) {
    if (species && c.species !== species) continue;
    let a = m.get(c.cell);
    if (!a) {
      const e = effort.get(c.cell);
      a = { cell: c.cell, value: 0, sightings: 0, birds: 0, effortBirds: 0,
        minutes: e?.minutes ?? 0, checklists: e?.checklists ?? 0, top: [] };
      m.set(c.cell, a);
    }
    a.sightings += c.sightings;
    a.birds += c.birds;
    a.effortBirds += birdsForEffort(c);
    a.top.push({ species: c.species,
      value: metric === "sightings" ? c.sightings : metric === "perHour" ? birdsForEffort(c) : c.birds });
  }
  const out: CellAggregate[] = [];
  for (const a of m.values()) {
    if (metric === "perHour") {
      if (a.minutes < MIN_EFFORT_MINUTES) continue; // too little looking to work out a rate
      const h = a.minutes / 60;
      a.value = a.effortBirds / h;
      a.top = a.top.map((t) => ({ ...t, value: t.value / h }));
    } else {
      a.value = metric === "sightings" ? a.sightings : a.birds;
    }
    a.top = a.top.sort((x, y) => y.value - x.value).slice(0, 5);
    out.push(a);
  }
  // Keep a fixed order (by hexagon id), never by value: sorting by value would make React move
  // thousands of map shapes on every update, and the map would flicker while data streams in.
  return out.sort((x, y) => (x.cell < y.cell ? -1 : x.cell > y.cell ? 1 : 0));
}

/** The species on the map with their sightings, most first (for the Clear dialog's list). */
export function speciesBySightings(cells: Iterable<CellCount>): { name: string; sightings: number }[] {
  const m = new Map<string, number>();
  for (const c of cells) m.set(c.species, (m.get(c.species) ?? 0) + c.sightings);
  return [...m.entries()].map(([name, sightings]) => ({ name, sightings }))
    .sort((a, b) => b.sightings - a.sightings || a.name.localeCompare(b.name));
}
