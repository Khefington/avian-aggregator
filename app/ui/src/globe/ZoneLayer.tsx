import { Cartesian3, Color, type Entity, PolygonHierarchy } from "@cesium/engine";
import { memo, useEffect } from "react";
import type { Zone } from "../data/zones";
import { useCesium } from "./cesiumContext";
import { FLAT_ZONE_HEIGHT, ZONE_STYLE } from "./globeStyle";
import type { Layers, Profile } from "./globeTypes";

/**
 * Zones as Cesium entities: translucent polygons and, in the full profile, translucent extruded
 * volumes (control zones as cylinders, sanctuaries as low blocks) to show Cesium's translucency.
 */
export const ZoneLayer = memo(function ZoneLayer({ zones, layers, profile }: { zones: Zone[];
  layers: Layers; profile: Profile }) {
  const { scene } = useCesium();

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
      const extruded = profile.extrudeZones && st.extrudeM > 0 ? st.extrudeM : undefined;
      const height = extruded ? 0 : FLAT_ZONE_HEIGHT;
      if (z.geometry.type === "Point") {
        const [lo, la] = z.geometry.coordinates;
        const r = (z.properties.radiusKm ?? 10) * 1000;
        added.push(cesiumWidget.entities.add({
          name: z.properties.name,
          position: Cartesian3.fromDegrees(lo, la),
          ellipse: { semiMajorAxis: r, semiMinorAxis: r, height, extrudedHeight: extruded,
            material: fill, outline: true, outlineColor: line,
            granularity: profile.name === "low" ? Math.PI / 24 : Math.PI / 90 },
        }));
      } else if (z.geometry.type === "Polygon") {
        const ring = z.geometry.coordinates[0].flatMap(([lo, la]) => [lo, la]);
        added.push(cesiumWidget.entities.add({
          name: z.properties.name,
          polygon: { hierarchy: new PolygonHierarchy(Cartesian3.fromDegreesArray(ring)), height,
            extrudedHeight: extruded, material: fill, outline: true, outlineColor: line },
        }));
      }
    });
    // Entity geometry is built in web workers. In request-render mode nothing redraws when it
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
  }, [cesiumWidget, zones, layers, profile, scene]);
  return null;
});
