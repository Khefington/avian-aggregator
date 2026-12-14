import { geoAlbers, geoPath, type GeoProjection } from "d3-geo";
import type { Feature, FeatureCollection, Geometry } from "geojson";
import { cellToBoundary } from "h3-js";
import { feature, merge, mesh } from "topojson-client";
import type { GeometryCollection, Topology } from "topojson-specification";
// Public-domain US Census state outlines, built into the page: no map server needed, works offline.
import usTopology from "us-atlas/states-10m.json";

// The 2D map's projection (an equal-area view fitted to the lower 48) and its ready-made outlines.
export const WIDTH = 960;
export const HEIGHT = 600;
// State codes outside the lower 48: Alaska, Hawaii, Puerto Rico and the territories.
const NOT_CONTINENTAL = new Set(["02", "15", "60", "66", "69", "72", "78"]);

const topo = usTopology as unknown as Topology<{ states: GeometryCollection }>;
const lower48 = {
  ...topo.objects.states,
  geometries: topo.objects.states.geometries.filter((g) => !NOT_CONTINENTAL.has(String(g.id))),
};
const statesFc = feature(topo, lower48) as unknown as FeatureCollection<Geometry>;
const outline = merge(topo, lower48.geometries as never) as Geometry;
const borders = mesh(topo, lower48 as never, (a, b) => a !== b) as Geometry;

const projection: GeoProjection = geoAlbers().fitExtent([[8, 8], [WIDTH - 8, HEIGHT - 8]], statesFc);
const path = geoPath(projection);
export const statesPath = path(statesFc) ?? "";
export const outlinePath = path(outline as unknown as Feature) ?? "";
export const bordersPath = path(borders as unknown as Feature) ?? "";

/** Working out a hexagon's outline is slow, so each one is worked out once and remembered. */
const hexCache = new Map<string, string>();
export function hexPath(cell: string): string {
  let d = hexCache.get(cell);
  if (d === undefined) {
    const pts = cellToBoundary(cell).map(([lat, lng]) => projection([lng, lat]));
    d = pts.every(Boolean)
      ? "M" + pts.map((p) => `${p![0].toFixed(1)},${p![1].toFixed(1)}`).join("L") + "Z"
      : "";
    hexCache.set(cell, d);
  }
  return d;
}
