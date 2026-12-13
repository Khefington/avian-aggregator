import { Cartesian3, Color, Material, PointPrimitiveCollection, PolylineCollection } from "@cesium/engine";
import { useEffect } from "react";
import type { Track } from "../data/types";
import { useCesium } from "./cesiumContext";
import { GLOBE_COLOR, trackColor } from "./globeStyle";
import type { Profile } from "./globeTypes";
import { fixArc, progressAt, routeArc } from "./trackArcs";

const positions = (pts: [number, number, number][]) =>
  Cartesian3.fromDegreesArrayHeights(pts.flatMap(([lo, la, h]) => [lo, la, h]));

/**
 * Each tagged bird's predicted route as a dashed arc, its actual fixes as a solid arc over it (the
 * progress so far), and a dot where it is now. Three collections, three draw calls in all.
 */
export function TrackLayer({ tracks, version, profile, visible, species }: { tracks: Map<string, Track>;
  version: number; profile: Profile; visible: boolean; species: string | null }) {
  const { scene } = useCesium();
  useEffect(() => {
    if (!scene || !visible) return;
    const routes = new PolylineCollection();
    const lines = new PolylineCollection();
    const heads = new PointPrimitiveCollection();
    const outline = Color.fromCssColorString(GLOBE_COLOR);
    const low = profile.name === "low";
    for (const t of tracks.values()) {
      if (species && t.species !== species) continue;
      const color = Color.fromCssColorString(trackColor(t.species));
      const last = t.points[t.points.length - 1];
      const id = { kind: "track", tagId: t.tagId, species: t.species, fixes: t.fixes,
        progress: t.plan && last ? progressAt(t.plan, last[2]) : null };
      if (t.plan) {
        routes.add({ id, positions: positions(routeArc(t.plan)), width: low ? 1.5 : 2,
          material: Material.fromType("PolylineDash", { color: color.withAlpha(0.75),
            gapColor: Color.TRANSPARENT, dashLength: 14 }) });
      }
      const pts = fixArc(t, profile.trackPoints);
      if (pts.length > 1) {
        lines.add({ id, positions: positions(pts), width: low ? 3 : 4,
          material: Material.fromType("Color", { color }) });
      }
      if (pts.length) {
        const [lo, la, h] = pts[pts.length - 1];
        heads.add({ id, position: Cartesian3.fromDegrees(lo, la, h), pixelSize: low ? 7 : 9,
          color, outlineColor: outline, outlineWidth: 2 });
      }
    }
    scene.primitives.add(routes);
    scene.primitives.add(lines);
    scene.primitives.add(heads);
    scene.requestRender();
    return () => {
      if (scene.isDestroyed()) return;
      scene.primitives.remove(routes);
      scene.primitives.remove(lines);
      scene.primitives.remove(heads);
      scene.requestRender();
    };
  }, [scene, version, profile, visible, species]); // eslint-disable-line react-hooks/exhaustive-deps
  return null;
}
