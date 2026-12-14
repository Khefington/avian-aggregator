import { useEffect, useState } from "react";
import type { Pipeline } from "../data/types";
import type { ScenarioState } from "../data/useScenario";

const fmt = new Intl.NumberFormat();
const RATES = [1000, 5000, 10000, 20000];
const DURATIONS = [
  { label: "Until stopped", s: 0 },
  { label: "30 s", s: 30 },
  { label: "1 min", s: 60 },
  { label: "5 min", s: 300 },
];

interface Props {
  scenario: ScenarioState;
  /** The server's counting rate and Kafka backlog (the same numbers as the top bar). */
  pipeline: Pipeline | null;
}

/**
 * Plays the simulated birding scenario at a chosen rate, either straight into Kafka or as files in
 * the inbox, and shows what was sent next to what the map counted.
 */
export function ScenarioPanel({ scenario, pipeline }: Props) {
  const { status, error, setStatus, setError } = scenario;
  const [mode, setMode] = useState<"KAFKA" | "FILES">("KAFKA");
  const [rate, setRate] = useState(5000);
  const [duration, setDuration] = useState(60);
  const [autoClear, setAutoClear] = useState(false);
  const [keep, setKeep] = useState<string[]>([]);
  const [allSpecies, setAllSpecies] = useState<string[]>([]);

  useEffect(() => {
    if (!autoClear || allSpecies.length) return;
    fetch("/api/scenario/species").then((r) => r.json()).then(setAllSpecies).catch(() => {});
  }, [autoClear, allSpecies.length]);

  const running = status?.running ?? false;

  const start = async () => {
    setError(null);
    const r = await fetch("/api/scenario/start", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({
        mode, rate, durationSeconds: duration || null,
        // Clear automatically halfway through (needs a fixed length of run).
        ...(autoClear && duration ? { autoResetAtSeconds: Math.floor(duration / 2), retainSpecies: keep } : {}),
      }),
    });
    const body = await r.json();
    if (!r.ok) setError(body.error ?? `HTTP ${r.status}`);
    else setStatus(body);
  };

  const stop = async () => {
    const r = await fetch("/api/scenario/stop", { method: "POST" });
    if (r.ok) setStatus(await r.json());
  };

  const sent = status?.sentSightings ?? 0;
  const backlog = pipeline?.backlog ?? null;
  const waitingFiles = status?.inboxWaitingFiles ?? 0;
  const activeMode = running ? status?.mode : mode;

  return (
    <section className="scenario" aria-label="Scenario player">
      <div className="panel-head">
        <h2>Scenario player</h2>
        {running && <span className="badge running">Running</span>}
      </div>
      <p className="sub">Simulated birders across the US. Choose how the data enters and how fast.</p>

      <div className="segmented full" role="group" aria-label="Input path">
        <button aria-pressed={activeMode === "KAFKA"} disabled={running} onClick={() => setMode("KAFKA")}>
          Direct to Kafka
        </button>
        <button aria-pressed={activeMode === "FILES"} disabled={running} onClick={() => setMode("FILES")}>
          Files to inbox
        </button>
      </div>
      <p className="hint-text">
        {activeMode === "FILES"
          ? "A checklist file and a sightings file land in the inbox every second and go through the normal file path: settle time, claim, chunked transactions. Expect a few seconds of extra delay."
          : "Every 100 ms the batch is one Kafka transaction, with the same exactly-once and Clear rules as file ingest."}
      </p>

      <label className="field">
        <span>Rate (sightings per second)</span>
        <input type="number" min={1} max={50000} step={100} value={rate} disabled={running}
          onChange={(e) => setRate(Math.max(1, Math.min(50000, Number(e.target.value) || 1)))} />
      </label>
      <div className="chips">
        {RATES.map((r) => (
          <button key={r} className="chip" aria-pressed={rate === r} disabled={running}
            onClick={() => setRate(r)}>{fmt.format(r)}/s</button>
        ))}
      </div>

      <label className="field">
        <span>Run for</span>
        <select value={duration} disabled={running} onChange={(e) => setDuration(Number(e.target.value))}>
          {DURATIONS.map((d) => <option key={d.s} value={d.s}>{d.label}</option>)}
        </select>
      </label>

      <label className="check">
        <input type="checkbox" checked={autoClear} disabled={running || !duration}
          onChange={(e) => setAutoClear(e.target.checked)} />
        <span>Auto-Clear halfway{!duration ? " (needs a fixed duration)" : ""}</span>
      </label>
      {autoClear && !!duration && (
        <div className="keep-picker">
          <span className="hint-text">Keep these species through the Clear:</span>
          <div className="chips">
            {allSpecies.map((sp) => (
              <button key={sp} className="chip small" aria-pressed={keep.includes(sp)} disabled={running}
                onClick={() => setKeep((k) => (k.includes(sp) ? k.filter((x) => x !== sp) : [...k, sp]))}>
                {sp}
              </button>
            ))}
          </div>
        </div>
      )}

      <button className={running ? "danger wide" : "primary wide"} onClick={running ? stop : start}>
        {running ? "Stop" : "Start"}
      </button>

      <dl className="readouts">
        <div><dt>Target</dt><dd>{fmt.format(running ? status!.targetRate : rate)}/s</dd></div>
        <div><dt>Sent</dt><dd>{fmt.format(running ? status!.sentPerSecond : 0)}/s</dd></div>
        <div><dt>Processed</dt><dd>{fmt.format(pipeline?.processedPerSecond ?? 0)}/s</dd></div>
        <div><dt>Sent total</dt><dd>{fmt.format(sent)}</dd></div>
        <div title="Every record the run sent (sightings, checklists, GPS fixes, routes, zones) divided by its running time. Kept until the next run starts.">
          <dt>Run average</dt><dd>{status?.runId ? `${fmt.format(status.averagePerSecond)}/s` : "–"}</dd>
        </div>
        <div title="Sighting records in Kafka the aggregator hasn't processed yet (consumer lag)">
          <dt>Backlog in Kafka</dt><dd>{backlog === null ? "–" : fmt.format(backlog)}</dd>
        </div>
        {(status?.mode === "FILES" || waitingFiles > 0) && (
          <div title="Sighting files in the inbox that the ingester hasn't picked up yet">
            <dt>Files waiting</dt><dd>{fmt.format(waitingFiles)}</dd>
          </div>
        )}
        {status?.mode === "FILES" && <div><dt>Files written</dt><dd>{fmt.format(status.filesWritten)}</dd></div>}
      </dl>
      {status?.autoReset && (
        <p className="sub">
          {status.autoReset.resetId
            ? `Auto-Cleared at ${status.autoReset.atSeconds} s${status.autoReset.retainSpecies.length ? `, keeping ${status.autoReset.retainSpecies.join(", ")}` : ""}; ${fmt.format(status.autoReset.stragglersSent || status.autoReset.filesBeforeReset)} ${status.autoReset.stragglersSent ? "old-generation sightings" : "files"} sent around it to prove nothing leaks.`
            : `Will Clear at ${status.autoReset.atSeconds} s.`}
        </p>
      )}
      {status && !running && status.stoppedReason && (
        <p className="sub">Last run {status.stoppedReason}: {fmt.format(status.sentSightings)} sightings sent.</p>
      )}
      <p className="hint-text">Sent and processed are both 5-second averages, so they line up when
        the cluster keeps pace. A growing backlog means the target is above what this hardware sustains.</p>
      {(error || status?.lastError) && <p className="error-text" role="alert">{error ?? status?.lastError}</p>}
    </section>
  );
}
