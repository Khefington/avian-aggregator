import type { Profile } from "./globeTypes";

// The detail levels. "low" is for computers without a graphics card, where the browser draws WebGL
// on the CPU and every pixel costs: so draw fewer pixels and simpler shapes, and redraw less often.
// Both levels only redraw when the data changes, so a still globe costs nothing.
export const PROFILES: Record<"low" | "full", Profile> = {
  low: { name: "low", resolutionScale: 0.6, hexRes: 3, maxHexes: 1500, trackPoints: 40,
    rebuildMs: 4000, oit: false, labels: false },
  full: { name: "full", resolutionScale: 1, hexRes: 4, maxHexes: 20000, trackPoints: 120,
    rebuildMs: 1200, oit: true, labels: true },
};
