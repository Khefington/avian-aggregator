import { Cartesian3, Color, Math as CesiumMath } from "@cesium/engine";
import { useEffect } from "react";
import { useCesium } from "./cesiumContext";
import { GLOBE_COLOR } from "./globeStyle";

/**
 * Turns off everything the globe doesn't need: sun, moon, atmosphere, fog, lighting and extra
 * smoothing.
 */
export function SceneSetup() {
  const { scene, camera } = useCesium();
  useEffect(() => {
    if (!scene || !camera) return;
    const g = scene.globe;
    g.baseColor = Color.fromCssColorString(GLOBE_COLOR);
    g.showGroundAtmosphere = false;
    g.enableLighting = false;
    // no imagery or terrain, so rough map tiles look exactly the same
    g.maximumScreenSpaceError = 4;
    g.tileCacheSize = 32;
    g.showWaterEffect = false;
    scene.fog.enabled = false;
    if (scene.sun) scene.sun.show = false;
    if (scene.moon) scene.moon.show = false;
    scene.highDynamicRange = false;
    scene.postProcessStages.fxaa.enabled = false;
    scene.backgroundColor = Color.fromCssColorString("#0b0f16");
    // Tilted, looking north over the US, so the tracks' arcs stand out above the ground.
    camera.setView({
      destination: Cartesian3.fromDegrees(-97, 15, 5_600_000),
      orientation: { heading: 0, pitch: CesiumMath.toRadians(-66), roll: 0 },
    });
    scene.requestRender();
  }, [scene, camera]);
  return null;
}
