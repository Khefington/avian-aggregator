import {
  Cartesian3,
  Color,
  ColorGeometryInstanceAttribute,
  GeometryInstance,
  PerInstanceColorAppearance,
  PolygonGeometry,
  PolygonHierarchy,
  Primitive,
} from "@cesium/engine";
import { cellToBoundary } from "h3-js";
import { useEffect, useRef } from "react";
import type { CellAggregate } from "../data/aggregate";
import { radarColor, type RadarStep } from "../map/radar";
import type { Metric } from "../data/types";
import { useCesium } from "./cesiumContext";
import { HEX_HEIGHT } from "./globeStyle";
import type { Profile } from "./globeTypes";
import { mergeHexes } from "./mergeHexes";

/**
 * All hexagons as one shape (drawn in one go), rebuilt at most once per profile.rebuildMs. Built on
 * the spot, so it needs no background worker.
 */
export function HexLayer({ hexes, steps, metric, profile, visible, onDrawn }: { hexes: CellAggregate[];
  steps: RadarStep[]; metric: Metric; profile: Profile; visible: boolean;
  onDrawn: (n: number) => void }) {
  const { scene } = useCesium();
  const prim = useRef<Primitive | null>(null);
  const latest = useRef({ hexes, steps, metric });
  latest.current = { hexes, steps, metric };
  const timer = useRef<number | null>(null);
  const lastBuild = useRef(0);

  useEffect(() => {
    if (!scene) return;
    const build = () => {
      timer.current = null;
      lastBuild.current = performance.now();
      const { hexes: hs, steps: st, metric: me } = latest.current;
      let merged = mergeHexes(hs, profile.hexRes, me);
      if (merged.length > profile.maxHexes) {
        merged = [...merged].sort((a, b) => b.value - a.value).slice(0, profile.maxHexes);
      }
      const instances = merged.map((h) => {
        const ring = cellToBoundary(h.cell).flatMap(([la, lo]) => [lo, la]);
        return new GeometryInstance({
          id: { kind: "hex", cell: h.cell, value: h.value, sightings: h.sightings },
          geometry: new PolygonGeometry({
            polygonHierarchy: new PolygonHierarchy(Cartesian3.fromDegreesArray(ring)),
            height: HEX_HEIGHT,
            // hexagons are small: no need to split them into smaller pieces
            granularity: Math.PI / 18,
            vertexFormat: PerInstanceColorAppearance.FLAT_VERTEX_FORMAT,
          }),
          attributes: {
            color: ColorGeometryInstanceAttribute.fromColor(
              Color.fromCssColorString(radarColor(st, h.value)).withAlpha(0.82)),
          },
        });
      });
      const next = instances.length ? new Primitive({
        geometryInstances: instances,
        appearance: new PerInstanceColorAppearance({ flat: true, translucent: true }),
        asynchronous: false,
        compressVertices: true,
        releaseGeometryInstances: true,
      }) : null;
      if (scene.isDestroyed()) return;
      onDrawn(instances.length);
      if (prim.current) scene.primitives.remove(prim.current);
      prim.current = next;
      if (next) {
        next.show = visibleRef.current;
        scene.primitives.add(next);
      }
      scene.requestRender();
    };
    // A Clear empties the map: show that at once rather than up to rebuildMs later.
    if (!hexes.length && prim.current) {
      if (timer.current !== null) window.clearTimeout(timer.current);
      build();
      return;
    }
    // Rebuild now if the last build was long enough ago, otherwise when the interval ends.
    const wait = Math.max(0, profile.rebuildMs - (performance.now() - lastBuild.current));
    if (timer.current === null) timer.current = window.setTimeout(build, wait);
  }, [scene, hexes, steps, metric, profile]);

  const visibleRef = useRef(visible);
  visibleRef.current = visible;
  useEffect(() => {
    if (prim.current && scene && !scene.isDestroyed()) {
      prim.current.show = visible;
      scene.requestRender();
    }
  }, [visible, scene]);

  useEffect(() => () => {
    if (timer.current !== null) window.clearTimeout(timer.current);
    if (prim.current && scene && !scene.isDestroyed()) scene.primitives.remove(prim.current);
    prim.current = null;
  }, [scene]);
  return null;
}
