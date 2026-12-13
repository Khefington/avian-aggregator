import type { ZoneKind } from "../data/zones";

/** Track colors by species, in fixed order (validated: 3:1 contrast and CVD-safe on the globe). */
export const TRACK_COLORS = ["#3987e5", "#d95926", "#199e70", "#c98500", "#d55181", "#008300",
  "#9085e9", "#e66767"];
export const TRACKED_SPECIES = ["Sandhill Crane", "Mallard", "Common Loon", "Snowy Egret",
  "Bald Eagle", "Red-tailed Hawk", "American Robin", "Painted Bunting"];
export const trackColor = (species: string) => {
  const i = TRACKED_SPECIES.indexOf(species);
  return TRACK_COLORS[(i < 0 ? TRACKED_SPECIES.length - 1 : i) % TRACK_COLORS.length];
};

export const GLOBE_COLOR = "#16202e";
/** Hexagons sit at HEX_HEIGHT; flat zones float just above so their translucent fill tints them. */
export const HEX_HEIGHT = 1000;
export const FLAT_ZONE_HEIGHT = 2500;
export const ZONE_STYLE: Record<ZoneKind, { fill: string; alpha: number; line: string; extrudeM: number }> = {
  flyway: { fill: "#9db8e8", alpha: 0.16, line: "#c3d4f2", extrudeM: 0 },
  hpai: { fill: "#e34948", alpha: 0.38, line: "#ff8a88", extrudeM: 120_000 },
  sanctuary: { fill: "#1baf7a", alpha: 0.38, line: "#5fd3a4", extrudeM: 45_000 },
};
