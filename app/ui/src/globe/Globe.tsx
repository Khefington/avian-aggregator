import "./cesiumBase";
import { useMemo, useState } from "react";
import { BaseLines } from "./BaseLines";
import { CesiumHost } from "./CesiumHost";
import { FrameMeter } from "./FrameMeter";
import { GlobeErrorBoundary } from "./GlobeErrorBoundary";
import type { GlobeProps } from "./globeTypes";
import { HexLayer } from "./HexLayer";
import { NoWebGl } from "./NoWebGl";
import { Picker } from "./Picker";
import { PROFILES } from "./profiles";
import { detectRenderer } from "./renderer";
import { SceneSetup } from "./SceneSetup";
import { TrackLayer } from "./TrackLayer";
import { ZoneLayer } from "./ZoneLayer";

/**
 * The 3D globe, loaded only when it is first shown. It uses the Cesium engine directly
 * (cesiumContext.ts explains why); each layer is its own component that adds and removes its own
 * shapes.
 */
export default function Globe(props: GlobeProps) {
  const renderer = useMemo(() => detectRenderer(), []);
  const want = props.detail === "low" || props.detail === "full" ? props.detail
    : renderer.software ? "low" : "full";
  const profile = PROFILES[want];
  const [drawn, setDrawn] = useState(0);

  if (!renderer.webgl) return <NoWebGl onUseCpu={props.onUseCpu} />;

  return (
    <GlobeErrorBoundary>
      <CesiumHost key={profile.name} profile={profile}>
        <SceneSetup />
        <BaseLines />
        <HexLayer hexes={props.hexes} steps={props.steps} metric={props.metric} profile={profile}
          visible={props.layers.hexes} onDrawn={setDrawn} />
        <TrackLayer tracks={props.tracks} version={props.tracksVersion} profile={profile}
          visible={props.layers.tracks} species={props.species} />
        <ZoneLayer zones={props.zones} layers={props.layers} profile={profile} />
        <FrameMeter renderer={renderer} profile={profile} hexes={drawn}
          tracks={props.tracks.size} onInfo={props.onInfo} />
        <Picker />
      </CesiumHost>
    </GlobeErrorBoundary>
  );
}
