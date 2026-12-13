import { Cartesian3, Color, Material, PolylineCollection } from "@cesium/engine";
import type { MultiLineString, MultiPolygon, Polygon as GeoPolygon } from "geojson";
import { memo, useEffect } from "react";
import { feature, mesh } from "topojson-client";
import type { GeometryCollection, Topology } from "topojson-specification";
import usTopology from "us-atlas/states-10m.json";
import landTopology from "world-atlas/land-110m.json";
import { useCesium } from "./cesiumContext";

/** Coastlines and state lines as one polyline collection: the whole "base map". */
export const BaseLines = memo(function BaseLines() {
  const { scene } = useCesium();
  useEffect(() => {
    if (!scene) return;
    const lines = new PolylineCollection();
    const add = (coords: number[][], color: ReturnType<typeof Color.fromCssColorString>, width: number) => {
      if (coords.length < 2) return;
      lines.add({ positions: Cartesian3.fromDegreesArrayHeights(coords.flatMap(([lo, la]) => [lo, la, 1500])),
        width, material: Material.fromType("Color", { color }) });
    };
    const land = feature(landTopology as unknown as Topology,
      (landTopology as unknown as Topology).objects.land as GeometryCollection);
    const coast = Color.fromCssColorString("#6f8199");
    for (const f of (land as unknown as { features: { geometry: GeoPolygon | MultiPolygon }[] }).features) {
      const polys = f.geometry.type === "Polygon" ? [f.geometry.coordinates] : f.geometry.coordinates;
      for (const p of polys) for (const ring of p) add(ring, coast, 1);
    }
    const states = mesh(usTopology as unknown as Topology,
      (usTopology as unknown as Topology).objects.states as GeometryCollection,
      (a, b) => a !== b) as MultiLineString;
    const stateColor = Color.fromCssColorString("#3d4b5f");
    for (const line of states.coordinates) add(line, stateColor, 1);
    scene.primitives.add(lines);
    scene.requestRender();
    return () => {
      if (!scene.isDestroyed()) scene.primitives.remove(lines);
    };
  }, [scene]);
  return null;
});
