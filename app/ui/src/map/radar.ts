import type { Metric } from "../data/types";

/**
 * A weather-radar style color scale (like the National Weather Service's): cyan and blue for light
 * activity, greens, then yellow, orange and red for heavy, magenta for extreme.
 *
 * The steps are fixed amounts, like on a radar, not relative to the current highest value. A
 * hexagon only changes color when its own value crosses a step, so the map stays steady while data
 * streams in, and the same color means the same amount on every screen.
 */
export interface RadarStep {
  min: number;
  color: string;
}

const COLORS = [
  "#04e9e7", // cyan
  "#019ff4", // blue
  "#02c802", // green
  "#008e00", // dark green
  "#fdf802", // yellow
  "#e5bc00", // amber
  "#fd9500", // orange
  "#fd0000", // red
  "#f800fd", // magenta
];

// The steps, per hexagon (about 1,770 square km). Birds run about 4 times sightings, because of
// flocks.
const THRESHOLDS: Record<Metric, number[]> = {
  sightings: [1, 2, 3, 5, 8, 13, 21, 34, 55],
  birds: [1, 4, 8, 16, 32, 64, 128, 256, 512],
  perHour: [0.5, 1, 2, 3, 5, 8, 13, 21, 34],
};

export function radarScale(metric: Metric): RadarStep[] {
  return THRESHOLDS[metric].map((min, i) => ({ min, color: COLORS[i] }));
}

export function radarColor(steps: RadarStep[], value: number): string {
  let color = steps[0].color;
  for (const s of steps) {
    if (value >= s.min) color = s.color;
    else break;
  }
  return color;
}
