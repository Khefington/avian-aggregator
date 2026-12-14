import { lazy, Suspense } from "react";
import type { GlobeProps } from "../globe/globeTypes";
import { UsMap } from "../map/UsMap";

// Each globe is downloaded only when someone first opens it: the WebGL globe brings Cesium with it;
// the CPU globe never loads Cesium at all.
const Globe = lazy(() => import("../globe/Globe"));
const CpuGlobe = lazy(() => import("../cpu/CpuGlobe"));

/**
 * The 2D map, or the globe (WebGL or CPU), filling the map panel. Its height can be dragged from
 * the corner.
 */
export function MapArea({ view3d, globe, speciesLabel }: { view3d: boolean; globe: GlobeProps;
  speciesLabel: string }) {
  if (!view3d) {
    return <UsMap cells={globe.hexes} metric={globe.metric} steps={globe.steps}
      speciesLabel={speciesLabel} />;
  }
  return (
    <div className="globe-wrap">
      <Suspense fallback={<div className="globe-message">Loading the globe…</div>}>
        {globe.detail === "cpu" ? <CpuGlobe {...globe} /> : <Globe {...globe} />}
      </Suspense>
    </div>
  );
}
