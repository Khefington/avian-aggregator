import { useCallback, useEffect, useRef, useState } from "react";
import type { Timeline as TimelineData } from "../data/types";

const RANGES = [
  { label: "15 min", ms: 15 * 60_000 },
  { label: "1 h", ms: 3_600_000 },
  { label: "6 h", ms: 6 * 3_600_000 },
  { label: "24 h", ms: 24 * 3_600_000 },
];
const W = 1000;
const H = 64;
const time = new Intl.DateTimeFormat(undefined, { hour: "numeric", minute: "2-digit", second: "2-digit" });
const hm = new Intl.DateTimeFormat(undefined, { hour: "numeric", minute: "2-digit" });

/** Time-label spacing: the smallest "round" interval giving at most about 8 labels. */
const TICK_STEPS = [10e3, 15e3, 30e3, 60e3, 120e3, 300e3, 600e3, 900e3, 1800e3, 3600e3, 7200e3,
  10800e3, 21600e3];
function ticks(from: number, to: number): number[] {
  const span = Math.max(1, to - from);
  const step = TICK_STEPS.find((s) => span / s <= 8) ?? TICK_STEPS[TICK_STEPS.length - 1];
  // Line ticks up with the clock (for example :00, :15), not with the start of the window.
  const offset = new Date(from).getTimezoneOffset() * 60_000;
  const out: number[] = [];
  for (let t = Math.ceil((from - offset) / step) * step + offset; t <= to; t += step) out.push(t);
  return out;
}
const tickLabel = (t: number, from: number, to: number) =>
  to - from <= 10 * 60_000 ? time.format(t) : hm.format(t);
const fmt = new Intl.NumberFormat();

interface Props {
  /** null means live */
  selectedAt: number | null;
  onSelect: (at: number | null) => void;
}

/**
 * The history slider: sightings per step across the chosen time range, with Clear markers. Click or
 * drag to see the map as it looked at that moment; "Live" goes back to the live map.
 */
export function Timeline({ selectedAt, onSelect }: Props) {
  const [rangeMs, setRangeMs] = useState(RANGES[1].ms);
  const [data, setData] = useState<TimelineData | null>(null);
  const [hoverT, setHoverT] = useState<number | null>(null);
  const svgRef = useRef<SVGSVGElement>(null);
  const dragging = useRef(false);

  // When live, the window moves along with the clock; when looking back it stays put, so the cursor
  // holds still.
  const [anchorTo, setAnchorTo] = useState<number | null>(null);
  useEffect(() => {
    setAnchorTo(selectedAt === null ? null : (a) => a ?? Date.now());
  }, [selectedAt === null]); // eslint-disable-line react-hooks/exhaustive-deps

  useEffect(() => {
    let stop = false;
    const load = async () => {
      const to = anchorTo ?? Date.now();
      try {
        const r = await fetch(`/api/history/timeline?from=${to - rangeMs}&to=${to}&points=250&fit=true`);
        if (r.ok && !stop) setData(await r.json());
      } catch {
        // the next check tries again
      }
    };
    load();
    const id = setInterval(load, anchorTo === null ? 3000 : 15000);
    return () => {
      stop = true;
      clearInterval(id);
    };
  }, [rangeMs, anchorTo]);

  const from = data?.fromMs ?? Date.now() - rangeMs;
  const to = data?.toMs ?? Date.now();
  const x = (t: number) => ((t - from) / Math.max(1, to - from)) * W;
  const tAt = useCallback((clientX: number) => {
    const r = svgRef.current?.getBoundingClientRect();
    if (!r) return null;
    const f = Math.min(1, Math.max(0, (clientX - r.left) / r.width));
    return Math.round(from + f * (to - from));
  }, [from, to]);

  const max = Math.max(1, ...(data?.points.map((p) => p.sightings) ?? [1]));
  const tickTimes = ticks(from, to);
  const fitted = data !== null && data.fromMs - data.requestedFromMs > 30_000;
  const barW = data ? Math.max(1, (data.stepMs / Math.max(1, to - from)) * W - 1) : 1;

  return (
    <section className="timeline" aria-label="History">
      <div className="timeline-bar">
        <div className="segmented small" role="group" aria-label="History range">
          {RANGES.map((r) => (
            <button key={r.label} aria-pressed={rangeMs === r.ms} onClick={() => setRangeMs(r.ms)}>
              {r.label}
            </button>
          ))}
        </div>
        <span className="timeline-state">
          {selectedAt === null
            ? "Live. Click or drag on the timeline to go back in time (last 24 h)."
            : `Showing the map as it was at ${time.format(selectedAt)}`}
        </span>
        <button className={selectedAt === null ? "live-pill on" : "live-pill"}
          onClick={() => onSelect(null)} disabled={selectedAt === null}>
          <span className="dot" aria-hidden /> Live
        </button>
      </div>

      <svg ref={svgRef} viewBox={`0 0 ${W} ${H}`} preserveAspectRatio="none" className="timeline-chart"
        role="slider" aria-label="Point in time" aria-valuemin={from} aria-valuemax={to}
        aria-valuenow={selectedAt ?? to} tabIndex={0}
        onKeyDown={(e) => {
          if (e.key === "ArrowLeft" || e.key === "ArrowRight") {
            const step = e.shiftKey ? 60_000 : 10_000;
            const cur = selectedAt ?? to;
            const next = cur + (e.key === "ArrowLeft" ? -step : step);
            onSelect(next >= Date.now() ? null : Math.max(from, next));
            e.preventDefault();
          }
        }}
        onPointerDown={(e) => {
          dragging.current = true;
          (e.target as Element).setPointerCapture?.(e.pointerId);
          const t = tAt(e.clientX);
          if (t !== null) onSelect(t);
        }}
        onPointerMove={(e) => {
          const t = tAt(e.clientX);
          setHoverT(t);
          if (dragging.current && t !== null) onSelect(t);
        }}
        onPointerUp={() => (dragging.current = false)}
        onPointerLeave={() => setHoverT(null)}>
        {tickTimes.map((t) => (
          <line key={`g${t}`} x1={x(t)} x2={x(t)} y1={0} y2={H} className="tl-grid" />
        ))}
        <line x1={0} x2={W} y1={H - 0.5} y2={H - 0.5} className="tl-baseline" />
        {data?.points.map((p) => {
          const h = Math.max(1, (p.sightings / max) * (H - 14));
          return <rect key={p.t} x={x(p.t)} y={H - h} width={barW} height={h} rx={1} className="tl-bar" />;
        })}
        {data?.resets.map((r) => (
          <g key={r.resetId}>
            <line x1={x(r.atMs)} x2={x(r.atMs)} y1={0} y2={H} className="tl-reset" />
          </g>
        ))}
        {selectedAt !== null && (
          <line x1={x(selectedAt)} x2={x(selectedAt)} y1={0} y2={H} className="tl-cursor" />
        )}
        {hoverT !== null && <line x1={x(hoverT)} x2={x(hoverT)} y1={0} y2={H} className="tl-hover" />}
      </svg>

      <div className="timeline-ticks" aria-hidden>
        {tickTimes.map((t) => {
          const pct = ((t - from) / Math.max(1, to - from)) * 100;
          // Keep the end labels inside the box instead of half off the edge.
          const align = pct < 6 ? "start" : pct > 94 ? "end" : "mid";
          return (
            <span key={t} className={`tick ${align}`} style={{ left: `${pct}%` }}>
              {tickLabel(t, from, to)}
            </span>
          );
        })}
      </div>

      <div className="timeline-axis">
        <span>
          {fitted
            ? `From first activity (nothing earlier in the last ${RANGES.find((r) => r.ms === rangeMs)?.label})`
            : time.format(from)}
        </span>
        <span className="tl-legend">
          <span className="tl-key bar" /> sightings counted
          <span className="tl-key reset" /> Clear
          {hoverT !== null && <b> · {time.format(hoverT)}</b>}
          {data && data.points.length > 0 && <> · peak {fmt.format(max)} per {Math.round(data.stepMs / 1000)} s</>}
        </span>
        <span>{anchorTo === null ? "now" : time.format(to)}</span>
      </div>
    </section>
  );
}
