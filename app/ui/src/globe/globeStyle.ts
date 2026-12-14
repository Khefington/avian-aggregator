import type { ZoneKind } from "../data/zones";

/**
 * Track colors by species, in a fixed order (checked to be readable on the globe and for color-
 * blind viewers).
 */
export const TRACK_COLORS = ["#3987e5", "#d95926", "#199e70", "#c98500", "#d55181", "#008300",
  "#9085e9", "#e66767"];
/** The tagged species, in the order their colors are given out. */
export const TRACKED_SPECIES = ["Sandhill Crane", "Mallard", "Common Loon", "Snowy Egret",
  "Bald Eagle", "Red-tailed Hawk", "American Robin", "Painted Bunting"];
export const trackColor = (species: string) => {
  const i = TRACKED_SPECIES.indexOf(species);
  return TRACK_COLORS[(i < 0 ? TRACKED_SPECIES.length - 1 : i) % TRACK_COLORS.length];
};

export const GLOBE_COLOR = "#16202e";
// Each layer has its own height, so nothing flickers or cuts through anything else: zones lie on
// the ground, hexagons float a little above them, and tracks arc far above both.
export const HEX_HEIGHT = 5_000;
/** Where a track's arc starts and ends: above the hexagons (in meters). */
export const TRACK_BASE_HEIGHT = 15_000;
export const ZONE_STYLE: Record<ZoneKind, { fill: string; alpha: number; line: string }> = {
  flyway: { fill: "#9db8e8", alpha: 0.16, line: "#c3d4f2" },
  hpai: { fill: "#e34948", alpha: 0.38, line: "#ff8a88" },
  sanctuary: { fill: "#1baf7a", alpha: 0.38, line: "#5fd3a4" },
};
