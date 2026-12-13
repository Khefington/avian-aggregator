import { Cartesian3, Color, type Entity, PolygonHierarchy } from "@cesium/engine";
import { memo, useEffect } from "react";
import type { Zone } from "../data/zones";
import { useCesium } from "./cesiumContext";
import { ZONE_STYLE } from "./globeStyle";
import type { Layers, Profile } from "./globeTypes";
import { zoneOutline } from "./zoneOutline";

/**
 * Zones as translucent fills draped on the ground (Cesium ground primitives) with ground-clamped
 * outlines. On the ground they can't cut through the hexagons or tracks, which float above.
 */
export const ZoneLayer = memo(function ZoneLayer({ zones, layers, profile }: { zones: Zone[];
  layers: Layers; profile: Profile }) {
  const { cesiumWidget } = useCesium();
  useEffect(() => {
    if (!cesiumWidget) return;
    const added: Entity[] = [];
    zones.forEach((z) => {
      const kind = z.properties.kind;
      if (!layers[kind]) return;
      const st = ZONE_STYLE[kind];
      const fill = Color.fromCssColorString(st.fill).withAlpha(st.alpha);
      const line = Color.fromCssColorString(st.line).withAlpha(0.9);
      const name = z.properties.name;
      if (z.geometry.type === "Point") {
        const [lo, la] = z.geometry.coordinates;
        const r = (z.properties.radiusKm ?? 10) * 1000;
        // No height: Cesium drapes the ellipse on the ground.
        added.push(cesiumWidget.entities.add({ name, position: Cartesian3.fromDegrees(lo, la),
          ellipse: { semiMajorAxis: r, semiMinorAxis: r, material: fill,
            granularity: profile.name === "low" ? Math.PI / 24 : Math.PI / 90 } }));
      } else if (z.geometry.type === "Polygon") {
        const ring = z.geometry.coordinates[0].flatMap(([lo, la]) => [lo, la]);
        added.push(cesiumWidget.entities.add({ name,
          polygon: { hierarchy: new PolygonHierarchy(Cartesian3.fromDegreesArray(ring)),
            material: fill } }));
      }
      added.push(cesiumWidget.entities.add({ name, polyline: {
        positions: Cartesian3.fromDegreesArray(zoneOutline(z).flat()),
        clampToGround: true, width: 2, material: line } }));
    });
    // Ground geometry is built in web workers. In request-render mode nothing redraws when it
    // arrives, so keep asking for frames until the entity display reports ready (max 60 s).
    let tries = 0;
    const id = window.setInterval(() => {
      if (cesiumWidget.isDestroyed() || ++tries > 240) return window.clearInterval(id);
      cesiumWidget.scene.requestRender();
      if (tries > 2 && cesiumWidget.dataSourceDisplay.ready) {
        cesiumWidget.scene.requestRender();
        window.clearInterval(id);
      }
    }, 250);
    return () => {
      window.clearInterval(id);
      if (cesiumWidget.isDestroyed()) return;
      added.forEach((e) => cesiumWidget.entities.remove(e));
    };
  }, [cesiumWidget, zones, layers, profile]);
  return null;
});
