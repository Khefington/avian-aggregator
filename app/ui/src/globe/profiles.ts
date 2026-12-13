import type { Profile } from "./globeTypes";

// Detail profiles. "low" is for software WebGL (no GPU): every pixel costs CPU, so draw fewer of
// them, fewer and simpler shapes, and redraw less often. The scene only renders when data changes
// (requestRenderMode) in both profiles, so an idle globe costs nothing.
export const PROFILES: Record<"low" | "full", Profile> = {
  low: { name: "low", resolutionScale: 0.6, hexRes: 3, maxHexes: 1500, trackPoints: 25,
    rebuildMs: 4000, extrudeZones: false, oit: false, labels: false },
  full: { name: "full", resolutionScale: 1, hexRes: 4, maxHexes: 20000, trackPoints: 120,
    rebuildMs: 1200, extrudeZones: true, oit: true, labels: true },
};
