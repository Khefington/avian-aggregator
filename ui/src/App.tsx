import { lazy, Suspense, useCallback, useEffect, useMemo, useRef, useState } from "react";
import { requestReset, useLiveState } from "./useLiveState";
import { UsMap, type CellAggregate } from "./UsMap";
import { Timeline } from "./Timeline";
import { ClearDialog } from "./ClearDialog";
import { GlobePanel, type GlobeStatus } from "./GlobePanel";
import type { Detail, Layers } from "./globe/Globe";
import { fetchZones, type Zone } from "./zones";

// The globe (Cesium) is its own chunk: it downloads only when someone opens the 3D view.
const Globe = lazy(() => import("./globe/Globe"));

function loadPref<T>(key: string, fallback: T): T {
  try {
    const v = localStorage.getItem(key);
    return v ? (JSON.parse(v) as T) : fallback;
  } catch {
    return fallback;
  }
}
function savePref(key: string, v: unknown) {
  try {
    localStorage.setItem(key, JSON.stringify(v));
  } catch {
    // storage unavailable: the choice just isn't remembered
  }
}
import { ScenarioPanel } from "./ScenarioPanel";
import { useScenario } from "./useScenario";
import { birdsForEffort, keyOf, MIN_EFFORT_MINUTES, type CellCount, type EffortCount, type HistoricalMap,
  type Metric, type Pipeline } from "./types";
import { radarScale } from "./radar";

const fmt = new Intl.NumberFormat();
const fmt1 = new Intl.NumberFormat(undefined, { maximumFractionDigits: 1 });
const fmtRate = new Intl.NumberFormat(undefined, { maximumFractionDigits: 0 });
const clock = new Intl.DateTimeFormat(undefined, { hour: "numeric", minute: "2-digit", second: "2-digit" });

const METRICS: { id: Metric; label: string }[] = [
  { id: "sightings", label: "Sightings" },
  { id: "birds", label: "Birds" },
  { id: "perHour", label: "Birds / hour" },
];

/**
 * True when the backlog is meaningfully larger than it was ~10 s ago: the input is arriving faster
 * than the cluster processes it. A single number can't say that; its direction can.
 */
function useFallingBehind(pipeline: Pipeline | null): boolean {
  const history = useRef<{ t: number; b: number }[]>([]);
  const [behind, setBehind] = useState(false);
  useEffect(() => {
    if (!pipeline || pipeline.backlog === null) return;
    const h = history.current;
    h.push({ t: pipeline.sampledAtMs, b: pipeline.backlog });
    while (h.length > 1 && pipeline.sampledAtMs - h[0].t > 12_000) h.shift();
    const old = h[0];
    const grew = pipeline.sampledAtMs - old.t >= 8_000 && pipeline.backlog > old.b + 1_000;
    setBehind(grew && pipeline.backlog > 2_000);
  }, [pipeline]);
  return behind;
}

/** Loads the map at a past moment; debounced so dragging the scrubber doesn't flood the server. */
function useHistoricalMap(at: number | null) {
  const [map, setMap] = useState<HistoricalMap | null>(null);
  useEffect(() => {
    if (at === null) {
      setMap(null);
      return;
    }
    const ctrl = new AbortController();
    const id = setTimeout(async () => {
      try {
        const r = await fetch(`/api/history/map?at=${at}`, { signal: ctrl.signal });
        if (r.ok) setMap(await r.json());
      } catch {
        /* superseded by a newer request */
      }
    }, 120);
    return () => {
      clearTimeout(id);
      ctrl.abort();
    };
  }, [at]);
  return map;
}

export function App() {
  const live = useLiveState();
  const [view3d, setView3d] = useState<boolean>(() => loadPref("avian.view3d", false));
  const [layers, setLayersState] = useState<Layers>(() => loadPref("avian.layers",
    { hexes: true, tracks: true, flyway: true, hpai: true, sanctuary: true }));
  const [detail, setDetailState] = useState<Detail>(() => loadPref("avian.detail", "auto" as Detail));
  const [zones, setZones] = useState<Zone[]>([]);
  const [globeStatus, setGlobeStatus] = useState<GlobeStatus | null>(null);
  const setLayers = (l: Layers) => { setLayersState(l); savePref("avian.layers", l); };
  const setDetail = (d: Detail) => { setDetailState(d); savePref("avian.detail", d); };
  const toggle3d = (on: boolean) => { setView3d(on); savePref("avian.view3d", on); };
  const onGlobeInfo = useCallback((i: GlobeStatus) => setGlobeStatus(i), []);
  useEffect(() => {
    if (view3d && !zones.length) fetchZones().then(setZones).catch(() => setZones([]));
  }, [view3d, zones.length]);
  const scenario = useScenario();
  const behind = useFallingBehind(live.pipeline);
  const [metric, setMetric] = useState<Metric>("sightings");
  const [species, setSpecies] = useState<string | null>(null);
  const [confirming, setConfirming] = useState(false);
  const [resetError, setResetError] = useState<string | null>(null);
  const [historyAt, setHistoryAt] = useState<number | null>(null);
  const history = useHistoricalMap(historyAt);
  const steps = useMemo(() => radarScale(metric), [metric]);

  // The data on screen: the live stream, or the map at the chosen moment.
  const viewing = historyAt !== null && history !== null;
  const source = useMemo(() => {
    if (viewing) {
      const cells = new Map<string, CellCount>(history!.cells.map((c) => [keyOf(c), c]));
      const effort = new Map<string, EffortCount>(history!.effort.map((e) => [e.cell, e]));
      return { cells, effort, totals: history!.totals };
    }
    return { cells: live.cells, effort: live.effort, totals: live.totals };
  }, [viewing, history, live.version]); // eslint-disable-line react-hooks/exhaustive-deps

  const totalHours = source.totals.minutes / 60;

  // Per-species totals for the ranked list.
  const speciesTotals = useMemo(() => {
    const m = new Map<string, { sightings: number; birds: number; effortBirds: number }>();
    for (const c of source.cells.values()) {
      const t = m.get(c.species) ?? { sightings: 0, birds: 0, effortBirds: 0 };
      t.sightings += c.sightings;
      t.birds += c.birds;
      t.effortBirds += birdsForEffort(c);
      m.set(c.species, t);
    }
    return [...m.entries()]
      .map(([name, t]) => ({
        name, sightings: t.sightings, birds: t.birds,
        value: metric === "perHour" ? (totalHours > 0 ? t.effortBirds / totalHours : 0) : t[metric],
      }))
      .sort((a, b) => b.value - a.value || a.name.localeCompare(b.name));
  }, [source, metric, totalHours]);

  // Per-hexagon values for the map, filtered to one species or summed across all.
  const hexes = useMemo<CellAggregate[]>(() => {
    const m = new Map<string, CellAggregate>();
    for (const c of source.cells.values()) {
      if (species && c.species !== species) continue;
      let a = m.get(c.cell);
      if (!a) {
        const e = source.effort.get(c.cell);
        a = { cell: c.cell, value: 0, sightings: 0, birds: 0, effortBirds: 0,
          minutes: e?.minutes ?? 0, checklists: e?.checklists ?? 0, top: [] };
        m.set(c.cell, a);
      }
      a.sightings += c.sightings;
      a.birds += c.birds;
      a.effortBirds += birdsForEffort(c);
      a.top.push({ species: c.species,
        value: metric === "sightings" ? c.sightings : metric === "perHour" ? birdsForEffort(c) : c.birds });
    }
    const out: CellAggregate[] = [];
    for (const a of m.values()) {
      if (metric === "perHour") {
        if (a.minutes < MIN_EFFORT_MINUTES) continue; // too little looking to estimate a rate
        const h = a.minutes / 60;
        a.value = a.effortBirds / h;
        a.top = a.top.map((t) => ({ ...t, value: t.value / h }));
      } else {
        a.value = metric === "sightings" ? a.sightings : a.birds;
      }
      a.top = a.top.sort((x, y) => y.value - x.value).slice(0, 5);
      out.push(a);
    }
    // A stable order (by cell id), never by value: re-sorting by value made React physically move
    // thousands of SVG nodes on every update, which is what made the map flash while data streamed.
    return out.sort((x, y) => (x.cell < y.cell ? -1 : x.cell > y.cell ? 1 : 0));
  }, [source, metric, species]);

  useEffect(() => {
    if (species && !speciesTotals.some((s) => s.name === species)) setSpecies(null);
  }, [species, speciesTotals]);

  const maxSpecies = speciesTotals[0]?.value ?? 0;
  const clearing = !live.reset.complete;

  const doReset = async (retain: string[]) => {
    setConfirming(false);
    setResetError(null);
    try {
      await requestReset(retain);
    } catch (e) {
      setResetError((e as Error).message);
    }
  };

  // Species on the live map (not a scrubbed past one), most sightings first, for the Clear dialog.
  const liveSpecies = useMemo(() => {
    const m = new Map<string, number>();
    for (const c of live.cells.values()) m.set(c.species, (m.get(c.species) ?? 0) + c.sightings);
    return [...m.entries()].map(([name, sightings]) => ({ name, sightings }))
      .sort((a, b) => b.sightings - a.sightings || a.name.localeCompare(b.name));
  }, [confirming]); // eslint-disable-line react-hooks/exhaustive-deps

  const processed = live.pipeline?.processedPerSecond ?? 0;
  const backlog = live.pipeline?.backlog ?? null;
  const sending = scenario.status?.running ? scenario.status.sentPerSecond : null;
  const pct = sending ? Math.round((processed / sending) * 100) : null;

  const showValue = (v: number) => (metric === "perHour" ? fmt1.format(v) : fmt.format(v));

  return (
    <div className="app">
      <header>
        <div className="brand">
          <h1>Avian Aggregator</h1>
          <span className={`conn conn-${live.connection}`} role="status">
            <span className="dot" aria-hidden />
            {live.connection === "live" ? "Live" : live.connection === "connecting" ? "Connecting…" : "Reconnecting…"}
            {live.reconnects > 0 && (
              <small title="Times this tab's live stream dropped and reconnected">
                {" "}· reconnected {live.reconnects}×
              </small>
            )}
          </span>
        </div>

        <dl className="stats">
          <div><dt>Sightings</dt><dd>{fmt.format(source.totals.sightings)}</dd></div>
          <div><dt>Birds</dt><dd>{fmt.format(source.totals.birds)}</dd></div>
          <div><dt>Species</dt><dd>{fmt.format(speciesTotals.length)}</dd></div>
          <div><dt>Observer hours</dt><dd>{fmt.format(Math.round(totalHours))}</dd></div>
          <div title="Sightings counted per second, averaged over 5 s (measured on the server)">
            <dt>Processed</dt>
            <dd>{viewing ? "–" : fmtRate.format(processed)}<small>/s</small></dd>
            {!viewing && sending !== null && (
              <small className="stat-sub">
                of {fmtRate.format(sending)}/s sent{pct === null ? "" : ` · ${pct}%`}
              </small>
            )}
          </div>
          <div title="Sighting records in Kafka not yet processed by the aggregator (consumer lag)">
            <dt>Backlog</dt>
            <dd className={behind ? "warn" : undefined}>
              {viewing || backlog === null ? "–" : fmt.format(backlog)}
            </dd>
            {!viewing && behind && <small className="stat-sub warn">falling behind</small>}
          </div>
        </dl>

        <div className="actions">
          <button className="danger-outline" disabled={clearing} onClick={() => setConfirming(true)}>
            {clearing ? "Clearing…" : "Clear…"}
          </button>
          {confirming && (
            <ClearDialog
              species={liveSpecies}
              onCancel={() => setConfirming(false)}
              onClear={doReset}
            />
          )}
        </div>
      </header>

      {clearing && (
        <div className="banner" role="status">
          Clearing: {live.reset.partitionsReset} of {live.reset.partitionCount} partitions done
        </div>
      )}
      {resetError && <div className="banner error" role="alert">{resetError}</div>}
      {historyAt !== null && (
        <div className={history?.archived ? "banner history archived" : "banner history"} role="status">
          <span>
            Viewing the map as it was at <b>{clock.format(historyAt)}</b>
            {history?.archived && (
              <> · <b>archived</b>: this was before a Clear
                {history.generationStartedAtMs === null ? "" : `, in the session that started ${clock.format(history.generationStartedAtMs)}`}</>
            )}
          </span>
          <button className="ghost" onClick={() => setHistoryAt(null)}>Back to live</button>
        </div>
      )}

      <main>
        <section className="map-panel">
          <div className="toolbar">
            <div className="segmented" role="group" aria-label="Metric">
              {METRICS.map((m) => (
                <button key={m.id} aria-pressed={metric === m.id} onClick={() => setMetric(m.id)}>
                  {m.label}
                </button>
              ))}
            </div>
            <label className="select">
              <span>Species</span>
              <select value={species ?? ""} onChange={(e) => setSpecies(e.target.value || null)}>
                <option value="">All species</option>
                {speciesTotals.map((s) => <option key={s.name} value={s.name}>{s.name}</option>)}
              </select>
            </label>
            <div className="segmented" role="group" aria-label="Map view">
              <button aria-pressed={!view3d} onClick={() => toggle3d(false)}>2D</button>
              <button aria-pressed={view3d} onClick={() => toggle3d(true)}>3D globe</button>
            </div>
            <span className="hint">{fmt.format(hexes.length)} hexagons</span>
          </div>
          {metric === "perHour" && (
            <p className="metric-note">
              Birds counted divided by hours of looking in each hexagon (hexagons with at least
              {" "}{MIN_EFFORT_MINUTES} min of effort). Raw counts mostly show where people go birding;
              this shows where the birds are.
            </p>
          )}
          {view3d ? (
            <div className="globe-wrap">
              <Suspense fallback={<div className="globe-message">Loading the globe…</div>}>
                <Globe hexes={hexes} steps={steps} metric={metric} tracks={live.tracks}
                  tracksVersion={live.tracksVersion} zones={zones} layers={layers} detail={detail}
                  species={species} onInfo={onGlobeInfo} />
              </Suspense>
            </div>
          ) : (
            <UsMap cells={hexes} metric={metric} steps={steps} speciesLabel={species ?? "all species"} />
          )}
          <Timeline selectedAt={historyAt} onSelect={setHistoryAt} />
        </section>

        <aside>
          {view3d && (
            <GlobePanel zones={zones} hexes={hexes} layers={layers} setLayers={setLayers}
              detail={detail} setDetail={setDetail} status={globeStatus} />
          )}
          <ScenarioPanel scenario={scenario} pipeline={live.pipeline} />
          <section className="species-panel">
            <h2>By species</h2>
            <p className="sub">
              {metric === "perHour" ? "Birds per hour of looking, nationwide"
                : metric === "birds" ? "Birds counted" : "Sightings reported"}. Select one to filter the map.
            </p>
            <ol className="species">
              {speciesTotals.map((s) => (
                <li key={s.name}>
                  <button aria-pressed={species === s.name}
                    onClick={() => setSpecies(species === s.name ? null : s.name)}>
                    <span className="name">{s.name}</span>
                    <span className="value">{showValue(s.value)}</span>
                    <span className="bar" aria-hidden>
                      <span style={{ width: `${maxSpecies ? (s.value / maxSpecies) * 100 : 0}%` }} />
                    </span>
                  </button>
                </li>
              ))}
              {speciesTotals.length === 0 && <li className="none">Nothing yet</li>}
            </ol>
          </section>
        </aside>
      </main>
    </div>
  );
}
