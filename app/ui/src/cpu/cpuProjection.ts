import { geoDistance, geoOrthographic, type GeoProjection } from "d3-geo";

/**
 * Where the CPU globe is looking: the point in the middle of the view, and the zoom (1 = the whole
 * globe).
 */
export interface CpuView {
  lon: number;
  lat: number;
  zoom: number;
}

/** The Earth's radius in meters. */
export const EARTH_M = 6_371_000;

/** The view of the half of the Earth facing the viewer, centered on the view's point. */
export function projectionFor(view: CpuView, width: number, height: number): GeoProjection {
  return geoOrthographic()
    .rotate([-view.lon, -view.lat])
    .translate([width / 2, height / 2])
    .scale((Math.min(width, height) / 2.1) * view.zoom)
    .clipAngle(90)
    .precision(0.5);
}

/** True if [longitude, latitude] is on the side of the Earth facing the viewer. */
export function facing(view: CpuView, lon: number, lat: number): boolean {
  return geoDistance([view.lon, view.lat], [lon, lat]) < Math.PI / 2 - 0.01;
}

/**
 * Where on screen a point heightM above the ground appears. Seen from far away, a raised point sits
 * further from the globe's center, in proportion to its height.
 */
export function lifted(p: GeoProjection, lon: number, lat: number, heightM: number): [number, number] {
  const [x, y] = p([lon, lat]) ?? [0, 0];
  const [cx, cy] = p.translate();
  const k = 1 + heightM / EARTH_M;
  return [cx + (x - cx) * k, cy + (y - cy) * k];
}
