import { geoCircle, geoPath, type GeoProjection } from "d3-geo";
import type { Feature } from "geojson";
import { cellToBoundary, cellToLatLng } from "h3-js";
import type { CellAggregate } from "../data/aggregate";
import type { Track } from "../data/types";
import type { Zone } from "../data/zones";
import { coastlines, stateLines } from "../globe/baseGeometry";
import { GLOBE_COLOR, trackColor, ZONE_STYLE } from "../globe/globeStyle";
import type { Layers } from "../globe/globeTypes";
import { fixArc, routeArc } from "../globe/trackArcs";
import { radarColor, type RadarStep } from "../map/radar";
import { type CpuView, facing, lifted } from "./cpuProjection";

/** Everything the CPU globe draws. */
export interface CpuScene {
  hexes: CellAggregate[];
  steps: RadarStep[];
  tracks: Map<string, Track>;
  zones: Zone[];
  layers: Layers;
  species: string | null;
}

let base: { coast: Feature; states: Feature } | null = null;
function baseMap() {
  base ??= {
    coast: { type: "Feature", properties: {}, geometry: { type: "MultiLineString", coordinates: coastlines() } },
    states: { type: "Feature", properties: {}, geometry: { type: "MultiLineString", coordinates: stateLines() } },
  };
  return base;
}

/**
 * Draws the whole globe on a plain canvas, from the ground up. Returns how many hexagons were
 * drawn.
 */
export function drawCpuGlobe(ctx: CanvasRenderingContext2D, p: GeoProjection, view: CpuView,
  w: number, h: number, scene: CpuScene): number {
  const path = geoPath(p, ctx);
  ctx.clearRect(0, 0, w, h);
  ctx.beginPath();
  path({ type: "Sphere" });
  ctx.fillStyle = GLOBE_COLOR;
  ctx.fill();

  // Zones on the ground first, so everything else is drawn over them.
  for (const z of scene.zones) {
    if (!scene.layers[z.properties.kind]) continue;
    const st = ZONE_STYLE[z.properties.kind];
    const shape: Feature = z.geometry.type === "Point" ? { type: "Feature", properties: {},
      geometry: geoCircle().center(z.geometry.coordinates as [number, number])
        .radius((z.properties.radiusKm ?? 10) / 111.2)() } : z;
    ctx.beginPath();
    path(shape);
    ctx.globalAlpha = st.alpha;
    ctx.fillStyle = st.fill;
    ctx.fill();
    ctx.globalAlpha = 0.9;
    ctx.strokeStyle = st.line;
    ctx.lineWidth = 1.5;
    ctx.stroke();
    ctx.globalAlpha = 1;
  }

  const { coast, states } = baseMap();
  ctx.lineWidth = 1;
  ctx.strokeStyle = "#3d4b5f";
  ctx.beginPath();
  path(states);
  ctx.stroke();
  ctx.strokeStyle = "#6f8199";
  ctx.beginPath();
  path(coast);
  ctx.stroke();

  let drawn = 0;
  if (scene.layers.hexes) {
    for (const hx of scene.hexes) {
      const [la, lo] = cellToLatLng(hx.cell);
      if (!facing(view, lo, la)) continue;
      const ring = cellToBoundary(hx.cell);
      ctx.beginPath();
      ring.forEach(([bla, blo], i) => {
        const [x, y] = p([blo, bla]) ?? [0, 0];
        if (i === 0) ctx.moveTo(x, y);
        else ctx.lineTo(x, y);
      });
      ctx.closePath();
      ctx.fillStyle = radarColor(scene.steps, hx.value);
      ctx.fill();
      drawn++;
    }
  }
  if (scene.layers.tracks) drawTracks(ctx, p, view, scene);
  return drawn;
}

/**
 * Dashed planned routes, solid lines over them for the distance flown, and a dot where each bird is
 * now.
 */
function drawTracks(ctx: CanvasRenderingContext2D, p: GeoProjection, view: CpuView, scene: CpuScene) {
  const line = (pts: [number, number, number][]) => {
    ctx.beginPath();
    let pen = false;
    for (const [lo, la, hm] of pts) {
      if (!facing(view, lo, la)) {
        pen = false;
        continue;
      }
      const [x, y] = lifted(p, lo, la, hm);
      if (pen) ctx.lineTo(x, y);
      else ctx.moveTo(x, y);
      pen = true;
    }
    ctx.stroke();
  };
  for (const t of scene.tracks.values()) {
    if (scene.species && t.species !== scene.species) continue;
    const color = trackColor(t.species);
    ctx.strokeStyle = color;
    if (t.plan) {
      ctx.setLineDash([8, 6]);
      ctx.lineWidth = 1.5;
      ctx.globalAlpha = 0.75;
      line(routeArc(t.plan));
      ctx.setLineDash([]);
      ctx.globalAlpha = 1;
    }
    const pts = fixArc(t, 60);
    ctx.lineWidth = 3;
    if (pts.length > 1) line(pts);
    const head = pts[pts.length - 1];
    if (head && facing(view, head[0], head[1])) {
      const [x, y] = lifted(p, head[0], head[1], head[2]);
      ctx.beginPath();
      ctx.arc(x, y, 4.5, 0, 2 * Math.PI);
      ctx.fillStyle = color;
      ctx.fill();
      ctx.lineWidth = 2;
      ctx.strokeStyle = GLOBE_COLOR;
      ctx.stroke();
    }
  }
}
