import { useCallback, useEffect, useMemo, useState } from "react";
import { hexesOf, speciesBySightings, speciesTotalsOf } from "../data/aggregate";
import { keyOf, MIN_EFFORT_MINUTES, type CellCount, type EffortCount, type Metric } from "../data/types";
import { useFallingBehind } from "../data/useFallingBehind";
import { useHistoricalMap } from "../data/useHistoricalMap";
import { requestReset, useLiveState } from "../data/useLiveState";
import { useScenario } from "../data/useScenario";
import { zonesFrom } from "../data/zones";
import { radarScale } from "../map/radar";
import { Timeline } from "../map/Timeline";
import { LayersPanel, type GlobeStatus } from "../panels/LayersPanel";
import { ScenarioPanel } from "../panels/ScenarioPanel";
import { AppHeader } from "./AppHeader";
import { MapArea } from "./MapArea";
import { MapToolbar } from "./MapToolbar";
import { Sidebar } from "./Sidebar";
import { SpeciesList } from "./SpeciesList";
import { StatusBanners } from "./StatusBanners";
import { useViewPrefs } from "./useViewPrefs";

/**
 * The whole page: takes the live data (or the map at a past moment) and lays out the header, the
 * map or globe, and the side panels.
 */
export function App() {
  const live = useLiveState();
  const prefs = useViewPrefs();
  const [expanded, setExpanded] = useState(false);
  const [globeStatus, setGlobeStatus] = useState<GlobeStatus | null>(null);
  const onGlobeInfo = useCallback((i: GlobeStatus) => setGlobeStatus(i), []);
  const zones = useMemo(() => zonesFrom(live.zones.values()),
    [live.zonesVersion]); // eslint-disable-line react-hooks/exhaustive-deps
  useEffect(() => {
    const onKey = (e: KeyboardEvent) => { if (e.key === "Escape") setExpanded(false); };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  }, []);
  const scenario = useScenario();
  const behind = useFallingBehind(live.pipeline);
  const [metric, setMetric] = useState<Metric>("sightings");
  const [species, setSpecies] = useState<string | null>(null);
  const [confirming, setConfirming] = useState(false);
  const [resetError, setResetError] = useState<string | null>(null);
  const [historyAt, setHistoryAt] = useState<number | null>(null);
  const history = useHistoricalMap(historyAt);
  const steps = useMemo(() => radarScale(metric), [metric]);

  // What's on screen: the live map, or the map at the moment picked on the history slider.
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

  // Species on the live map (not a past one), most sightings first, for the Clear dialog.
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

      <main className={expanded ? "expanded" : undefined}>
        <Sidebar tab={prefs.tab} onTab={prefs.setTab} panels={{
          birds: <SpeciesList speciesTotals={speciesTotals} metric={metric} species={species}
            onSpecies={setSpecies} />,
          scenario: <ScenarioPanel scenario={scenario} pipeline={live.pipeline} />,
          layers: <LayersPanel zones={zones} hexes={hexes} layers={prefs.layers}
            setLayers={prefs.setLayers} detail={prefs.detail} setDetail={prefs.setDetail}
            status={prefs.view3d ? globeStatus : null} globeOpen={prefs.view3d}
            onOpenGlobe={() => prefs.toggle3d(true)} />,
        }} />

        <section className="map-panel">
          <MapToolbar metric={metric} onMetric={setMetric} species={species} onSpecies={setSpecies}
            speciesTotals={speciesTotals} view3d={prefs.view3d} onView3d={prefs.toggle3d}
            hexCount={hexes.length} expanded={expanded} onExpand={setExpanded} />
          {metric === "perHour" && (
            <p className="metric-note">
              Birds counted divided by hours of looking in each hexagon (hexagons with at least
              {" "}{MIN_EFFORT_MINUTES} min of effort). Raw counts mostly show where people go birding;
              this shows where the birds are.
            </p>
          )}
          <MapArea view3d={prefs.view3d} speciesLabel={species ?? "all species"} globe={{
            hexes, steps, metric, tracks: live.tracks, tracksVersion: live.tracksVersion, zones,
            layers: prefs.layers, detail: prefs.detail, species, onInfo: onGlobeInfo,
            onUseCpu: () => prefs.setDetail("cpu") }} />
          {!expanded && <Timeline selectedAt={historyAt} onSelect={setHistoryAt} />}
        </section>
      </main>
    </div>
  );
}
