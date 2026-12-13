import type { CellAggregate } from "../data/aggregate";
import type { RadarStep } from "../map/radar";
import type { Metric, Track } from "../data/types";
import type { Zone } from "../data/zones";
import type { RendererInfo } from "./renderer";

/** Globe rendering: WebGL picked automatically, low or full detail, or CPU only (no WebGL). */
export type Detail = "auto" | "low" | "full" | "cpu";

export interface Profile {
  name: "low" | "full";
  resolutionScale: number;
  /** H3 resolution hexagons are merged to (the data is resolution 4). */
  hexRes: number;
  maxHexes: number;
  trackPoints: number;
  rebuildMs: number;
  oit: boolean;
  labels: boolean;
}

/** Which globe layers are shown. */
export interface Layers {
  hexes: boolean;
  tracks: boolean;
  flyway: boolean;
  hpai: boolean;
  sanctuary: boolean;
}

/** What the globe reports once a second, for the panel. */
export interface GlobeInfo {
  renderer: RendererInfo;
  profile: Profile["name"] | "cpu";
  hexes: number;
  tracks: number;
  lastFrameMs: number | null;
}

export interface GlobeProps {
  hexes: CellAggregate[];
  steps: RadarStep[];
  metric: Metric;
  tracks: Map<string, Track>;
  tracksVersion: number;
  zones: Zone[];
  layers: Layers;
  detail: Detail;
  /** Only this species' tracks (the map's species filter), or all. */
  species: string | null;
  onInfo: (info: GlobeInfo) => void;
  /** Switch to the CPU renderer (offered when the browser has no WebGL). */
  onUseCpu?: () => void;
}
