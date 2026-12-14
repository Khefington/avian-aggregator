import { geoCircle } from "d3-geo";
import type { Zone } from "../data/zones";

/**
 * A zone's outline as a closed ring of [longitude, latitude]: the shape's outline, or the circle's
 * edge.
 */
export function zoneOutline(z: Zone): [number, number][] {
  if (z.geometry.type === "Polygon") return z.geometry.coordinates[0] as [number, number][];
  if (z.geometry.type !== "Point") return [];
  const [lo, la] = z.geometry.coordinates;
  const radiusDeg = ((z.properties.radiusKm ?? 10) / 6371) * (180 / Math.PI);
  return geoCircle().center([lo, la]).radius(radiusDeg).precision(6)().coordinates[0] as [number, number][];
}
