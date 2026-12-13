import { Cartesian3, Color, Math as CesiumMath } from "@cesium/engine";
import { useEffect } from "react";
import { useCesium } from "./cesiumContext";
import { GLOBE_COLOR } from "./globeStyle";

/** Strips the scene to the bone: no sun, moon, atmosphere, fog, lighting, FXAA or HDR. */
export function SceneSetup() {
  const { scene, camera } = useCesium();
  useEffect(() => {
    if (!scene || !camera) return;
    const g = scene.globe;
    g.baseColor = Color.fromCssColorString(GLOBE_COLOR);
    g.showGroundAtmosphere = false;
    g.enableLighting = false;
    g.maximumScreenSpaceError = 4; // no imagery or terrain: coarse tiles look identical
    g.tileCacheSize = 32;
    g.showWaterEffect = false;
    scene.fog.enabled = false;
    if (scene.sun) scene.sun.show = false;
    if (scene.moon) scene.moon.show = false;
    scene.highDynamicRange = false;
    scene.postProcessStages.fxaa.enabled = false;
    scene.backgroundColor = Color.fromCssColorString("#0b0f16");
    // Tilted, looking north over the US: extruded translucent zones read as volumes, not discs.
    camera.setView({
      destination: Cartesian3.fromDegrees(-97, 15, 5_600_000),
      orientation: { heading: 0, pitch: CesiumMath.toRadians(-66), roll: 0 },
    });
    scene.requestRender();
  }, [scene, camera]);
  return null;
}
