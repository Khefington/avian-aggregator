import { geoDistance, geoOrthographic, type GeoProjection } from "d3-geo";

/** Where the CPU globe looks: the point at the center of the view, and the zoom (1 = whole globe). */
export interface CpuView {
  lon: number;
  lat: number;
  zoom: number;
}

export const EARTH_M = 6_371_000;

/** An orthographic projection of the visible hemisphere, centered on the view. */
export function projectionFor(view: CpuView, width: number, height: number): GeoProjection {
  return geoOrthographic()
    .rotate([-view.lon, -view.lat])
    .translate([width / 2, height / 2])
    .scale((Math.min(width, height) / 2.1) * view.zoom)
    .clipAngle(90)
    .precision(0.5);
}

/** True if [lon, lat] is on the hemisphere facing the viewer. */
export function facing(view: CpuView, lon: number, lat: number): boolean {
  return geoDistance([view.lon, view.lat], [lon, lat]) < Math.PI / 2 - 0.01;
}

/**
 * The screen position of [lon, lat] raised {@code heightM} above the ground: in an orthographic
 * view a raised point sits further from the globe's center by the same ratio.
 */
export function lifted(p: GeoProjection, lon: number, lat: number, heightM: number): [number, number] {
  const [x, y] = p([lon, lat]) ?? [0, 0];
  const [cx, cy] = p.translate();
  const k = 1 + heightM / EARTH_M;
  return [cx + (x - cx) * k, cy + (y - cy) * k];
}
