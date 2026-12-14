import { useEffect, useMemo, useRef, useState } from "react";
import type { GlobeProps } from "../globe/globeTypes";
import { pickAt } from "./cpuPick";
import { type CpuView, projectionFor } from "./cpuProjection";
import { drawCpuGlobe, type CpuScene } from "./drawCpuGlobe";

const RENDERER = { webgl: false, webgl2: false, renderer: "CPU: 2D canvas, no WebGL", software: true };

/**
 * The globe without WebGL: a view of the Earth from space drawn with d3 on a plain canvas. The
 * canvas is set up to stay in normal memory, so the CPU, not the graphics card, draws it. It only
 * redraws when the data or the view changes. Drag to turn it, scroll to zoom, click to see what's
 * there.
 */
export default function CpuGlobe(props: GlobeProps) {
  const wrap = useRef<HTMLDivElement>(null);
  const canvas = useRef<HTMLCanvasElement>(null);
  const [size, setSize] = useState({ w: 800, h: 600 });
  const [view, setView] = useState<CpuView>({ lon: -97, lat: 38, zoom: 1.6 });
  const [pick, setPick] = useState<{ x: number; y: number; text: string } | null>(null);
  const drag = useRef<{ x: number; y: number; view: CpuView; moved: boolean } | null>(null);
  const stats = useRef({ drawn: 0, ms: null as number | null });

  useEffect(() => {
    const el = wrap.current;
    if (!el) return;
    const ro = new ResizeObserver(([e]) => setSize({ w: Math.round(e.contentRect.width),
      h: Math.round(e.contentRect.height) }));
    ro.observe(el);
    return () => ro.disconnect();
  }, []);

  const scene: CpuScene = useMemo(() => ({ hexes: props.hexes, steps: props.steps,
    tracks: props.tracks, zones: props.zones, layers: props.layers, species: props.species }),
  [props.hexes, props.steps, props.tracksVersion, props.zones, props.layers, props.species]); // eslint-disable-line react-hooks/exhaustive-deps
  const projection = useMemo(() => projectionFor(view, size.w, size.h), [view, size]);

  useEffect(() => {
    const c = canvas.current;
    if (!c) return;
    const id = requestAnimationFrame(() => {
      const ctx = c.getContext("2d", { willReadFrequently: true });
      if (!ctx) return;
      const t0 = performance.now();
      stats.current.drawn = drawCpuGlobe(ctx, projection, view, size.w, size.h, scene);
      stats.current.ms = performance.now() - t0;
    });
    return () => cancelAnimationFrame(id);
  }, [projection, scene, view, size]);

  useEffect(() => {
    const id = window.setInterval(() => props.onInfo({ renderer: RENDERER, profile: "cpu",
      hexes: stats.current.drawn, tracks: props.tracks.size, lastFrameMs: stats.current.ms }), 1000);
    return () => window.clearInterval(id);
  }, [props.onInfo, props.tracks]); // eslint-disable-line react-hooks/exhaustive-deps

  const onDown = (e: React.PointerEvent) => {
    (e.target as Element).setPointerCapture(e.pointerId);
    drag.current = { x: e.clientX, y: e.clientY, view, moved: false };
  };
  const onMove = (e: React.PointerEvent) => {
    const d = drag.current;
    if (!d) return;
    const dx = e.clientX - d.x;
    const dy = e.clientY - d.y;
    if (Math.abs(dx) + Math.abs(dy) > 3) d.moved = true;
    const k = 90 / (projection.scale() || 1);
    setView({ ...d.view, lon: d.view.lon - dx * k, lat: Math.max(-85, Math.min(85, d.view.lat + dy * k)) });
  };
  const onUp = (e: React.PointerEvent) => {
    const d = drag.current;
    drag.current = null;
    if (d && !d.moved) {
      const r = (e.target as Element).getBoundingClientRect();
      const x = e.clientX - r.left;
      const y = e.clientY - r.top;
      const text = pickAt(projection, scene, x, y);
      setPick(text ? { x, y, text } : null);
    }
  };
  const onWheel = (e: React.WheelEvent) => {
    setView((v) => ({ ...v, zoom: Math.max(0.8, Math.min(12, v.zoom * Math.exp(-e.deltaY * 0.0015))) }));
  };

  return (
    <div ref={wrap} className="cpu-globe" onWheel={onWheel}>
      <canvas ref={canvas} width={size.w} height={size.h} onPointerDown={onDown}
        onPointerMove={onMove} onPointerUp={onUp} aria-label="Globe (CPU rendering)" />
      {pick && <div className="globe-pick" style={{ left: pick.x + 12, top: pick.y + 12 }}>{pick.text}</div>}
    </div>
  );
}
