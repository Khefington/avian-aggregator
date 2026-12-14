import type { MultiLineString, MultiPolygon, Polygon as GeoPolygon } from "geojson";
import { feature, mesh } from "topojson-client";
import type { GeometryCollection, Topology } from "topojson-specification";
import usTopology from "us-atlas/states-10m.json";
import landTopology from "world-atlas/land-110m.json";

// The background map, shared by both globe renderers: coastlines (Natural Earth, public domain) and
// US state lines, built into the page. Nothing here uses Cesium, so the CPU renderer doesn't have
// to load it.

/** Every coastline as [longitude, latitude] lines. */
export function coastlines(): number[][][] {
  const land = feature(landTopology as unknown as Topology,
    (landTopology as unknown as Topology).objects.land as GeometryCollection);
  const out: number[][][] = [];
  for (const f of (land as unknown as { features: { geometry: GeoPolygon | MultiPolygon }[] }).features) {
    const polys = f.geometry.type === "Polygon" ? [f.geometry.coordinates] : f.geometry.coordinates;
    for (const p of polys) for (const ring of p) out.push(ring);
  }
  return out;
}

/** The borders between US states, as [longitude, latitude] lines. */
export function stateLines(): number[][][] {
  const states = mesh(usTopology as unknown as Topology,
    (usTopology as unknown as Topology).objects.states as GeometryCollection,
    (a, b) => a !== b) as MultiLineString;
  return states.coordinates;
}
