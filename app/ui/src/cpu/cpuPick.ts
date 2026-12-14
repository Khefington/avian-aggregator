import type { GeoProjection } from "d3-geo";
import { getResolution, latLngToCell } from "h3-js";
import type { CellAggregate } from "../data/aggregate";
import type { Track } from "../data/types";
import { zoneContains } from "../data/zones";
import { trackText } from "../globe/trackText";
import { hexName } from "../map/hexName";
import type { CpuScene } from "./drawCpuGlobe";
import { lifted } from "./cpuProjection";
import { fixArc, progressAt } from "../globe/trackArcs";

/** What is under the pointer: a bird (within 10 pixels of its dot), a hexagon, or a zone. */
export function pickAt(p: GeoProjection, scene: CpuScene, x: number, y: number): string | null {
  if (scene.layers.tracks) {
    for (const t of scene.tracks.values()) {
      const head = fixArc(t, 2).at(-1);
      if (!head || (scene.species && t.species !== scene.species)) continue;
      const [hx, hy] = lifted(p, head[0], head[1], head[2]);
      if (Math.hypot(hx - x, hy - y) <= 10) return trackLine(t);
    }
  }
  const geo = p.invert?.([x, y]);
  if (!geo) return null;
  const [lon, lat] = geo;
  if (scene.layers.hexes && scene.hexes.length) {
    const cell = latLngToCell(lat, lon, getResolution(scene.hexes[0].cell));
    const hit = scene.hexes.find((h: CellAggregate) => h.cell === cell);
    if (hit) {
      return `Hexagon ${hexName(hit.cell)}: ${Math.round(hit.value * 10) / 10} (${hit.sightings} sightings)`;
    }
  }
  const zone = scene.zones.find((z) => scene.layers[z.properties.kind] && zoneContains(z, lon, lat));
  return zone ? zone.properties.name : null;
}

function trackLine(t: Track): string {
  const last = t.points.at(-1);
  return trackText({ tagId: t.tagId, species: t.species, fixes: t.fixes,
    progress: t.plan && last ? progressAt(t.plan, last[2]) : null });
}
