import "./cesiumBase";
import {
  Cartesian3,
  CesiumWidget,
  Color,
  ColorGeometryInstanceAttribute,
  type Entity,
  GeometryInstance,
  Material,
  Math as CesiumMath,
  PerInstanceColorAppearance,
  PointPrimitiveCollection,
  PolygonGeometry,
  PolygonHierarchy,
  PolylineCollection,
  Primitive,
  ScreenSpaceEventHandler,
  ScreenSpaceEventType,
  type Scene,
} from "@cesium/engine";
import { Component, createContext, memo, useContext, useEffect, useMemo, useRef, useState,
  type ReactNode } from "react";
import { cellToBoundary, cellToParent, getResolution } from "h3-js";
import { feature, mesh } from "topojson-client";
import type { GeometryCollection, Topology } from "topojson-specification";
import type { MultiLineString, Polygon as GeoPolygon, MultiPolygon } from "geojson";
import usTopology from "us-atlas/states-10m.json";
import landTopology from "world-atlas/land-110m.json";
import type { CellAggregate } from "../UsMap";
import { radarColor, type RadarStep } from "../radar";
import type { Metric, Track } from "../types";
import { MIN_EFFORT_MINUTES } from "../types";
import type { Zone, ZoneKind } from "../zones";
import { detectRenderer, type RendererInfo } from "./renderer";

// -------------------------------------------------------------------------------------------------
// Why not Resium: its single bundle references ~70 Cesium classes (KML, CZML, 3D Tiles, glTF,
// Google imagery...) at load time, so using it pulls in nearly all of Cesium (4.7 MB minified
// here). Driving @cesium/engine directly through this small context lets the bundler keep only
// what the globe uses.
// -------------------------------------------------------------------------------------------------
interface CesiumApi {
  widget: CesiumWidget;
  scene: Scene;
}
const CesiumCtx = createContext<CesiumApi | null>(null);

/** The same shape Resium's hook returns, so each layer reads like a Resium component. */
function useCesium(): { cesiumWidget?: CesiumWidget; scene?: Scene; camera?: Scene["camera"] } {
  const api = useContext(CesiumCtx);
  return api ? { cesiumWidget: api.widget, scene: api.scene, camera: api.scene.camera } : {};
}

/** Creates the widget once per profile (MSAA, OIT and resolution are fixed at creation). */
function CesiumHost({ profile, children }: { profile: Profile; children: ReactNode }) {
  const host = useRef<HTMLDivElement>(null);
  const [api, setApi] = useState<CesiumApi | null>(null);
  useEffect(() => {
    if (!host.current) return;
    const low = profile.name === "low";
    const widget = new CesiumWidget(host.current, {
      baseLayer: false,           // no imagery: nothing to download, nothing to texture
      skyBox: false,
      skyAtmosphere: false,
      scene3DOnly: true,
      requestRenderMode: true,    // draw only when something changed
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

// -------------------------------------------------------------------------------------------------
// Detail profiles. "low" is for software WebGL (no GPU): every pixel costs CPU, so draw fewer of
// them, fewer and simpler shapes, and redraw less often. The scene only renders when data changes
// (requestRenderMode) in both profiles, so an idle globe costs nothing.
// -------------------------------------------------------------------------------------------------
export type Detail = "auto" | "low" | "full";

interface Profile {
  name: "low" | "full";
  resolutionScale: number;
  /** H3 resolution hexagons are merged to (the data is resolution 4). */
  hexRes: number;
  maxHexes: number;
  trackPoints: number;
  rebuildMs: number;
  extrudeZones: boolean;
  oit: boolean;
  labels: boolean;
}

const PROFILES: Record<"low" | "full", Profile> = {
  low: { name: "low", resolutionScale: 0.6, hexRes: 3, maxHexes: 1500, trackPoints: 25,
    rebuildMs: 4000, extrudeZones: false, oit: false, labels: false },
  full: { name: "full", resolutionScale: 1, hexRes: 4, maxHexes: 20000, trackPoints: 120,
    rebuildMs: 1200, extrudeZones: true, oit: true, labels: true },
};

/** Track colors by species, in fixed order (validated: 3:1 contrast and CVD-safe on the globe). */
export const TRACK_COLORS = ["#3987e5", "#d95926", "#199e70", "#c98500", "#d55181", "#008300",
  "#9085e9", "#e66767"];
export const TRACKED_SPECIES = ["Sandhill Crane", "Mallard", "Common Loon", "Snowy Egret",
  "Bald Eagle", "Red-tailed Hawk", "American Robin", "Painted Bunting"];
const trackColor = (species: string) => {
  const i = TRACKED_SPECIES.indexOf(species);
  return TRACK_COLORS[(i < 0 ? TRACKED_SPECIES.length - 1 : i) % TRACK_COLORS.length];
};

const GLOBE_COLOR = "#16202e";
/** Hexagons sit at HEX_HEIGHT; flat zones float just above so their translucent fill tints them. */
const HEX_HEIGHT = 1000;
const FLAT_ZONE_HEIGHT = 2500;
const ZONE_STYLE: Record<ZoneKind, { fill: string; alpha: number; line: string; extrudeM: number }> = {
  flyway: { fill: "#9db8e8", alpha: 0.16, line: "#c3d4f2", extrudeM: 0 },
  hpai: { fill: "#e34948", alpha: 0.38, line: "#ff8a88", extrudeM: 120_000 },
  sanctuary: { fill: "#1baf7a", alpha: 0.38, line: "#5fd3a4", extrudeM: 45_000 },
};

export interface Layers {
  hexes: boolean;
  tracks: boolean;
  flyway: boolean;
  hpai: boolean;
  sanctuary: boolean;
}

interface GlobeProps {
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
  onInfo: (info: { renderer: RendererInfo; profile: Profile["name"]; hexes: number;
    tracks: number; lastFrameMs: number | null }) => void;
}

// -------------------------------------------------------------------------------------------------

export default function Globe(props: GlobeProps) {
  const renderer = useMemo(() => detectRenderer(), []);
  const profile = PROFILES[props.detail === "auto" ? (renderer.software ? "low" : "full") : props.detail];
  const [drawn, setDrawn] = useState(0);

  if (!renderer.webgl) return <NoWebGl />;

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

// -------------------------------------------------------------------------------------------------

/** Strips the scene to the bone: no sun, moon, atmosphere, fog, lighting, FXAA or HDR. */
function SceneSetup() {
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

/** Coastlines and state lines as one polyline collection: the whole "base map". */
const BaseLines = memo(function BaseLines() {
  const { scene } = useCesium();
  useEffect(() => {
    if (!scene) return;
    const lines = new PolylineCollection();
    const add = (coords: number[][], color: ReturnType<typeof Color.fromCssColorString>, width: number) => {
      if (coords.length < 2) return;
      lines.add({ positions: Cartesian3.fromDegreesArrayHeights(coords.flatMap(([lo, la]) => [lo, la, 1500])),
        width, material: Material.fromType("Color", { color }) });
    };
    const land = feature(landTopology as unknown as Topology,
      (landTopology as unknown as Topology).objects.land as GeometryCollection);
    const coast = Color.fromCssColorString("#6f8199");
    for (const f of (land as unknown as { features: { geometry: GeoPolygon | MultiPolygon }[] }).features) {
      const polys = f.geometry.type === "Polygon" ? [f.geometry.coordinates] : f.geometry.coordinates;
      for (const p of polys) for (const ring of p) add(ring, coast, 1);
    }
    const states = mesh(usTopology as unknown as Topology,
      (usTopology as unknown as Topology).objects.states as GeometryCollection,
      (a, b) => a !== b) as MultiLineString;
    const stateColor = Color.fromCssColorString("#3d4b5f");
    for (const line of states.coordinates) add(line, stateColor, 1);
    scene.primitives.add(lines);
    scene.requestRender();
    return () => {
      if (!scene.isDestroyed()) scene.primitives.remove(lines);
    };
  }, [scene]);
  return null;
});

// -------------------------------------------------------------------------------------------------

/** Merges resolution-4 hexagons into their parents for the low profile. */
function mergeHexes(hexes: CellAggregate[], res: number, metric: Metric): CellAggregate[] {
  if (!hexes.length || getResolution(hexes[0].cell) <= res) return hexes;
  const m = new Map<string, CellAggregate>();
  for (const h of hexes) {
    const p = cellToParent(h.cell, res);
    const a = m.get(p) ?? { cell: p, value: 0, sightings: 0, birds: 0, effortBirds: 0, minutes: 0,
      checklists: 0, top: [] };
    a.sightings += h.sightings;
    a.birds += h.birds;
    a.effortBirds += h.effortBirds;
    a.minutes += h.minutes;
    a.checklists += h.checklists;
    m.set(p, a);
  }
  // A parent covers 7 children's area: color it by density per child-sized area, so a merged map
  // reads on the same scale as the full one instead of looking 7x hotter.
  const area = 7 ** (getResolution(hexes[0].cell) - res);
  const out: CellAggregate[] = [];
  for (const a of m.values()) {
    if (metric === "perHour") {
      if (a.minutes < MIN_EFFORT_MINUTES) continue;
      a.value = a.effortBirds / (a.minutes / 60);
    } else {
      a.value = (metric === "sightings" ? a.sightings : a.birds) / area;
    }
    out.push(a);
  }
  return out;
}

/**
 * Every hexagon in one Primitive (one draw call), rebuilt at most once per profile.rebuildMs.
 * Built synchronously, so no web worker is needed for it.
 */
function HexLayer({ hexes, steps, metric, profile, visible, onDrawn }: { hexes: CellAggregate[];
  steps: RadarStep[]; metric: Metric; profile: Profile; visible: boolean;
  onDrawn: (n: number) => void }) {
  const { scene } = useCesium();
  const prim = useRef<Primitive | null>(null);
  const latest = useRef({ hexes, steps, metric });
  latest.current = { hexes, steps, metric };
  const timer = useRef<number | null>(null);
  const lastBuild = useRef(0);

  useEffect(() => {
    if (!scene) return;
    const build = () => {
      timer.current = null;
      lastBuild.current = performance.now();
      const { hexes: hs, steps: st, metric: me } = latest.current;
      let merged = mergeHexes(hs, profile.hexRes, me);
      if (merged.length > profile.maxHexes) {
        merged = [...merged].sort((a, b) => b.value - a.value).slice(0, profile.maxHexes);
      }
      const instances = merged.map((h) => {
        const ring = cellToBoundary(h.cell).flatMap(([la, lo]) => [lo, la]);
        return new GeometryInstance({
          id: { kind: "hex", cell: h.cell, value: h.value, sightings: h.sightings },
          geometry: new PolygonGeometry({
            polygonHierarchy: new PolygonHierarchy(Cartesian3.fromDegreesArray(ring)),
            height: HEX_HEIGHT,
            granularity: Math.PI / 18, // hexagons are small: no need to subdivide them
            vertexFormat: PerInstanceColorAppearance.FLAT_VERTEX_FORMAT,
          }),
          attributes: {
            color: ColorGeometryInstanceAttribute.fromColor(
              Color.fromCssColorString(radarColor(st, h.value)).withAlpha(0.82)),
          },
        });
      });
      const next = instances.length ? new Primitive({
        geometryInstances: instances,
        appearance: new PerInstanceColorAppearance({ flat: true, translucent: true }),
        asynchronous: false,
        compressVertices: true,
        releaseGeometryInstances: true,
      }) : null;
      if (scene.isDestroyed()) return;
      onDrawn(instances.length);
      if (prim.current) scene.primitives.remove(prim.current);
      prim.current = next;
      if (next) {
        next.show = visibleRef.current;
        scene.primitives.add(next);
      }
      scene.requestRender();
    };
    // Throttle: rebuild now if the last build was long enough ago, otherwise once the interval ends.
    const wait = Math.max(0, profile.rebuildMs - (performance.now() - lastBuild.current));
    if (timer.current === null) timer.current = window.setTimeout(build, wait);
  }, [scene, hexes, steps, metric, profile]);

  const visibleRef = useRef(visible);
  visibleRef.current = visible;
  useEffect(() => {
    if (prim.current && scene && !scene.isDestroyed()) {
      prim.current.show = visible;
      scene.requestRender();
    }
  }, [visible, scene]);

  useEffect(() => () => {
    if (timer.current !== null) window.clearTimeout(timer.current);
    if (prim.current && scene && !scene.isDestroyed()) scene.primitives.remove(prim.current);
    prim.current = null;
  }, [scene]);
  return null;
}

/** One polyline per tagged bird plus a dot at its newest fix: two collections, two draw calls. */
function TrackLayer({ tracks, version, profile, visible, species }: { tracks: Map<string, Track>;
  version: number; profile: Profile; visible: boolean; species: string | null }) {
  const { scene } = useCesium();
  useEffect(() => {
    if (!scene || !visible) return;
    const lines = new PolylineCollection();
    const heads = new PointPrimitiveCollection();
    const outline = Color.fromCssColorString(GLOBE_COLOR);
    for (const t of tracks.values()) {
      if (species && t.species !== species) continue;
      const pts = t.points.slice(-profile.trackPoints);
      if (!pts.length) continue;
      const color = Color.fromCssColorString(trackColor(t.species));
      if (pts.length > 1) {
        lines.add({
          id: { kind: "track", tagId: t.tagId, species: t.species, fixes: t.fixes },
          positions: Cartesian3.fromDegreesArrayHeights(pts.flatMap(([lo, la]) => [lo, la, 6000])),
          width: profile.name === "low" ? 1.5 : 2,
          material: Material.fromType("Color", { color: color.withAlpha(0.85) }),
        });
      }
      const [lo, la] = pts[pts.length - 1];
      heads.add({ id: { kind: "track", tagId: t.tagId, species: t.species, fixes: t.fixes },
        position: Cartesian3.fromDegrees(lo, la, 8000), pixelSize: profile.name === "low" ? 5 : 7,
        color, outlineColor: outline, outlineWidth: 1 });
    }
    scene.primitives.add(lines);
    scene.primitives.add(heads);
    scene.requestRender();
    return () => {
      if (scene.isDestroyed()) return;
      scene.primitives.remove(lines);
      scene.primitives.remove(heads);
      scene.requestRender();
    };
  }, [scene, version, profile, visible, species]); // eslint-disable-line react-hooks/exhaustive-deps
  return null;
}

/**
 * Zones as Cesium entities: translucent polygons and, in the full profile, translucent extruded
 * volumes (control zones as cylinders, sanctuaries as low blocks) to show Cesium's translucency.
 */
const ZoneLayer = memo(function ZoneLayer({ zones, layers, profile }: { zones: Zone[];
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

/** Reports the renderer, profile and how long the last frame took to draw. */
function FrameMeter({ renderer, profile, hexes, tracks, onInfo }: { renderer: RendererInfo;
  profile: Profile; hexes: number; tracks: number; onInfo: GlobeProps["onInfo"] }) {
  const { scene } = useCesium();
  const last = useRef<number | null>(null);
  useEffect(() => {
    if (!scene) return;
    let start = 0;
    const pre = () => { start = performance.now(); };
    const post = () => { last.current = performance.now() - start; };
    const rmPre = (scene as Scene).preRender.addEventListener(pre);
    const rmPost = (scene as Scene).postRender.addEventListener(post);
    const id = window.setInterval(() => onInfo({ renderer, profile: profile.name, hexes, tracks,
      lastFrameMs: last.current }), 1000);
    return () => { rmPre(); rmPost(); window.clearInterval(id); };
  }, [scene, renderer, profile, hexes, tracks, onInfo]);
  return null;
}

/** Click a hexagon, a track or a zone for a one-line description. */
function Picker() {
  const { scene, cesiumWidget } = useCesium();
  const [info, setInfo] = useState<{ x: number; y: number; text: string } | null>(null);
  useEffect(() => {
    if (!scene || !cesiumWidget) return;
    const h = new ScreenSpaceEventHandler(scene.canvas);
    h.setInputAction((e: { position: { x: number; y: number } }) => {
      const picked = scene.pick(e.position as never);
      const id = picked?.id;
      let text: string | null = null;
      if (id && typeof id === "object" && "kind" in id) {
        if (id.kind === "hex") text = `Hexagon ${id.cell}: ${Math.round(id.value * 10) / 10} (${id.sightings} sightings)`;
        if (id.kind === "track") text = `${id.tagId} · ${id.species} · ${id.fixes} fixes`;
      } else if (id && typeof id === "object" && "name" in id) {
        text = `${id.name}`;
      }
      setInfo(text ? { x: e.position.x, y: e.position.y, text } : null);
    }, ScreenSpaceEventType.LEFT_CLICK);
    return () => h.destroy();
  }, [scene, cesiumWidget]);
  if (!info) return null;
  return <div className="globe-pick" style={{ left: info.x + 12, top: info.y + 12 }}>{info.text}</div>;
}

// -------------------------------------------------------------------------------------------------

function NoWebGl() {
  return (
    <div className="globe-message" role="alert">
      <p><strong>This browser has no WebGL, so the 3D globe can't draw.</strong></p>
      <p>Cesium needs WebGL. Without a GPU, a browser can still provide it in software:</p>
      <ul>
        <li>Chrome / Edge on Linux: start with <code>--enable-unsafe-swiftshader</code>, or set the
          <code> EnableUnsafeSwiftShader</code> policy.</li>
        <li>Chrome / Edge on Windows: software WebGL (WARP) is used automatically; check
          <code> chrome://gpu</code> that WebGL isn't disabled.</li>
        <li>Firefox: uses Mesa llvmpipe when no GPU is present.</li>
      </ul>
      <p>The 2D map works everywhere.</p>
    </div>
  );
}

class GlobeErrorBoundary extends Component<{ children: ReactNode }, { error: string | null }> {
  state = { error: null as string | null };
  static getDerivedStateFromError(e: unknown) {
    return { error: String((e as Error)?.message ?? e) };
  }
  render() {
    if (this.state.error) {
      return <div className="globe-message" role="alert"><p><strong>The globe failed to start.</strong></p>
        <p>{this.state.error}</p><p>The 2D map works everywhere.</p></div>;
    }
    return this.props.children;
  }
}
