import { Cartesian3, Color, Material, PointPrimitiveCollection, PolylineCollection } from "@cesium/engine";
import { useEffect } from "react";
import type { Track } from "../data/types";
import { useCesium } from "./cesiumContext";
import { GLOBE_COLOR, trackColor } from "./globeStyle";
import type { Profile } from "./globeTypes";

/** One polyline per tagged bird plus a dot at its newest fix: two collections, two draw calls. */
export function TrackLayer({ tracks, version, profile, visible, species }: { tracks: Map<string, Track>;
  version: number; profile: Profile; visible: boolean; species: string | null }) {
  const { scene } = useCesium();
  useEffect(() => {
    if (!scene || !visible) return;
    const lines = new PolylineCollection();
    const heads = new PointPrimitiveCollection();
    const outline = Color.fromCssColorString(GLOBE_COLOR);
    for (const t of tracks.values()) {
      if (species && t.species !== species) continue;
      const pts = t.points.slice(-profile.trackPoints);
      if (!pts.length) continue;
      const color = Color.fromCssColorString(trackColor(t.species));
      if (pts.length > 1) {
        lines.add({
          id: { kind: "track", tagId: t.tagId, species: t.species, fixes: t.fixes },
          positions: Cartesian3.fromDegreesArrayHeights(pts.flatMap(([lo, la]) => [lo, la, 6000])),
          width: profile.name === "low" ? 1.5 : 2,
          material: Material.fromType("Color", { color: color.withAlpha(0.85) }),
        });
      }
      const [lo, la] = pts[pts.length - 1];
      heads.add({ id: { kind: "track", tagId: t.tagId, species: t.species, fixes: t.fixes },
        position: Cartesian3.fromDegrees(lo, la, 8000), pixelSize: profile.name === "low" ? 5 : 7,
        color, outlineColor: outline, outlineWidth: 1 });
    }
    scene.primitives.add(lines);
    scene.primitives.add(heads);
    scene.requestRender();
    return () => {
      if (scene.isDestroyed()) return;
      scene.primitives.remove(lines);
      scene.primitives.remove(heads);
      scene.requestRender();
    };
  }, [scene, version, profile, visible, species]); // eslint-disable-line react-hooks/exhaustive-deps
  return null;
}
