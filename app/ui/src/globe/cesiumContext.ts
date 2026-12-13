import type { CesiumWidget, Scene } from "@cesium/engine";
import { createContext, useContext } from "react";

// Why not Resium: its single bundle references ~70 Cesium classes (KML, CZML, 3D Tiles, glTF,
// Google imagery...) at load time, so using it pulls in nearly all of Cesium (4.7 MB minified
// here). Driving @cesium/engine directly through this small context lets the bundler keep only
// what the globe uses.
export interface CesiumApi {
  widget: CesiumWidget;
  scene: Scene;
}
export const CesiumCtx = createContext<CesiumApi | null>(null);

/** The same shape Resium's hook returns, so each layer reads like a Resium component. */
export function useCesium(): { cesiumWidget?: CesiumWidget; scene?: Scene; camera?: Scene["camera"] } {
  const api = useContext(CesiumCtx);
  return api ? { cesiumWidget: api.widget, scene: api.scene, camera: api.scene.camera } : {};
}
