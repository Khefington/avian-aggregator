import { lazy, Suspense, useCallback, useEffect, useMemo, useState } from "react";
import { hexesOf, speciesBySightings, speciesTotalsOf } from "../data/aggregate";
import { keyOf, MIN_EFFORT_MINUTES, type CellCount, type EffortCount, type Metric } from "../data/types";
import { useFallingBehind } from "../data/useFallingBehind";
import { useHistoricalMap } from "../data/useHistoricalMap";
import { requestReset, useLiveState } from "../data/useLiveState";
import { useScenario } from "../data/useScenario";
import { fetchZones, type Zone } from "../data/zones";
import type { Detail, Layers } from "../globe/globeTypes";
import { radarScale } from "../map/radar";
import { Timeline } from "../map/Timeline";
import { UsMap } from "../map/UsMap";
import { GlobePanel, type GlobeStatus } from "../panels/GlobePanel";
import { ScenarioPanel } from "../panels/ScenarioPanel";
import { AppHeader } from "./AppHeader";
import { MapToolbar } from "./MapToolbar";
import { loadPref, savePref } from "./prefs";
import { SpeciesList } from "./SpeciesList";
import { StatusBanners } from "./StatusBanners";

// The globe (Cesium) is its own chunk: it downloads only when someone opens the 3D view.
const Globe = lazy(() => import("../globe/Globe"));

/** The page: live (or scrubbed) data in, the map or globe and the panels around it out. */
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
  const speciesTotals = useMemo(() => speciesTotalsOf(source.cells.values(), metric, totalHours),
    [source, metric, totalHours]);
  const hexes = useMemo(() => hexesOf(source.cells.values(), source.effort, metric, species),
    [source, metric, species]);

  useEffect(() => {
    if (species && !speciesTotals.some((s) => s.name === species)) setSpecies(null);
  }, [species, speciesTotals]);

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
  const liveSpecies = useMemo(() => speciesBySightings(live.cells.values()),
    [confirming]); // eslint-disable-line react-hooks/exhaustive-deps

  return (
    <div className="app">
      <AppHeader live={live} totals={source.totals} speciesCount={speciesTotals.length}
        viewing={viewing} behind={behind}
        sending={scenario.status?.running ? scenario.status.sentPerSecond : null}
        clearing={!live.reset.complete} confirming={confirming} liveSpecies={liveSpecies}
        onConfirm={() => setConfirming(true)} onCancel={() => setConfirming(false)}
        onClear={doReset} />
      <StatusBanners reset={live.reset} resetError={resetError} historyAt={historyAt}
        history={history} onBackToLive={() => setHistoryAt(null)} />

      <main>
        <section className="map-panel">
          <MapToolbar metric={metric} onMetric={setMetric} species={species} onSpecies={setSpecies}
            speciesTotals={speciesTotals} view3d={view3d} onView3d={toggle3d}
            hexCount={hexes.length} />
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
          <SpeciesList speciesTotals={speciesTotals} metric={metric} species={species}
            onSpecies={setSpecies} />
        </aside>
      </main>
    </div>
  );
}
