import { geoArea, geoContains, geoDistance } from "d3-geo";
import type { Feature, FeatureCollection, Geometry } from "geojson";
import { cellToLatLng } from "h3-js";

export type ZoneKind = "flyway" | "hpai" | "sanctuary";

export interface ZoneProps {
  name: string;
  kind: ZoneKind;
  /** hpai zones are a Point plus a radius. */
  radiusKm?: number;
}

export type Zone = Feature<Geometry, ZoneProps>;

export const ZONE_LABELS: Record<ZoneKind, string> = {
  flyway: "Flyways",
  hpai: "Avian-flu control zones",
  sanctuary: "Nesting sanctuaries",
};

export async function fetchZones(): Promise<Zone[]> {
  const r = await fetch("/api/zones");
  if (!r.ok) throw new Error(`zones: HTTP ${r.status}`);
  const fc = (await r.json()) as FeatureCollection<Geometry, ZoneProps>;
  return fc.features.filter((f) => f.properties && f.properties.kind in ZONE_LABELS).map(fixWinding);
}

/**
 * d3's spherical geometry reads a polygon's ring direction: the wrong way round means "the whole
 * Earth except this area". GeoJSON files in the wild use either direction, so if a polygon covers
 * more than half the sphere, reverse its rings.
 */
function fixWinding(z: Zone): Zone {
  if (z.geometry.type !== "Polygon" || geoArea(z) <= 2 * Math.PI) return z;
  return { ...z, geometry: { ...z.geometry,
    coordinates: z.geometry.coordinates.map((ring) => [...ring].reverse()) } };
}

const EARTH_KM = 6371;

/** True if the point [lon, lat] is inside the zone. */
export function zoneContains(z: Zone, lon: number, lat: number): boolean {
  if (z.geometry.type === "Point") {
    const [zl, za] = z.geometry.coordinates;
    return geoDistance([zl, za], [lon, lat]) * EARTH_KM <= (z.properties.radiusKm ?? 10);
  }
  return geoContains(z, [lon, lat]);
}

/** Sightings inside each zone (by hexagon center), for whatever cells are on the map now. */
export function zoneCounts(zones: Zone[], cells: { cell: string; sightings: number }[]): number[] {
  const counts = zones.map(() => 0);
  for (const c of cells) {
    const [lat, lon] = cellToLatLng(c.cell);
    zones.forEach((z, i) => {
      if (zoneContains(z, lon, lat)) counts[i] += c.sightings;
    });
  }
  return counts;
}
