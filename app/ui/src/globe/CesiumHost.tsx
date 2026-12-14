import { CesiumWidget } from "@cesium/engine";
import { useEffect, useRef, useState, type ReactNode } from "react";
import { type CesiumApi, CesiumCtx } from "./cesiumContext";
import type { Profile } from "./globeTypes";

/**
 * Creates the 3D globe once per detail level (some quality settings can only be chosen when it is
 * created).
 */
export function CesiumHost({ profile, children }: { profile: Profile; children: ReactNode }) {
  const host = useRef<HTMLDivElement>(null);
  const [api, setApi] = useState<CesiumApi | null>(null);
  useEffect(() => {
    if (!host.current) return;
    const low = profile.name === "low";
    const widget = new CesiumWidget(host.current, {
      baseLayer: false,           // no satellite imagery: nothing to download or paint on the globe
      skyBox: false,
      skyAtmosphere: false,
      scene3DOnly: true,
      requestRenderMode: true,    // only redraw when something changed
      maximumRenderTimeChange: Infinity,
      orderIndependentTranslucency: profile.oit,
      msaaSamples: 1,
      useBrowserRecommendedResolution: low,
      targetFrameRate: low ? 20 : 45,
      creditContainer: document.createElement("div"),
      contextOptions: { webgl: { antialias: !low, powerPreference: "low-power", alpha: false,
        preserveDrawingBuffer: false } },
    });
    widget.resolutionScale = profile.resolutionScale;
    setApi({ widget, scene: widget.scene });
    return () => {
      setApi(null);
      widget.destroy();
    };
  }, [profile]);
  return (
    <div className="globe-canvas">
      <div ref={host} className="globe-host" />
      {api && <CesiumCtx.Provider value={api}>{children}</CesiumCtx.Provider>}
    </div>
  );
}
