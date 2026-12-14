import { Cartesian3, Color, Material, PolylineCollection } from "@cesium/engine";
import { memo, useEffect } from "react";
import { coastlines, stateLines } from "./baseGeometry";
import { useCesium } from "./cesiumContext";

/** Coastlines and state lines drawn as one set of lines: the globe's whole background map. */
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
    const coast = Color.fromCssColorString("#6f8199");
    for (const ring of coastlines()) add(ring, coast, 1);
    const stateColor = Color.fromCssColorString("#3d4b5f");
    for (const line of stateLines()) add(line, stateColor, 1);
    scene.primitives.add(lines);
    scene.requestRender();
    return () => {
      if (!scene.isDestroyed()) scene.primitives.remove(lines);
    };
  }, [scene]);
  return null;
});
