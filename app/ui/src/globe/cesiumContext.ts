import type { CesiumWidget, Scene } from "@cesium/engine";
import { createContext, useContext } from "react";

// Why not the Resium library: it loads about 70 Cesium parts we don't use (KML, 3D Tiles, Google
// imagery and so on), which pulls in nearly all of Cesium (4.7 MB). Using the Cesium engine
// directly through this small shared context keeps only what the globe uses.
export interface CesiumApi {
  widget: CesiumWidget;
  scene: Scene;
}
export const CesiumCtx = createContext<CesiumApi | null>(null);

/** Gives a layer the globe, its scene and its camera (the same shape Resium would give). */
export function useCesium(): { cesiumWidget?: CesiumWidget; scene?: Scene; camera?: Scene["camera"] } {
  const api = useContext(CesiumCtx);
  return api ? { cesiumWidget: api.widget, scene: api.scene, camera: api.scene.camera } : {};
}
