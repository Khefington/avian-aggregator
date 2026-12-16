import type { LiveState } from "../data/useLiveState";
import type { Totals } from "../data/types";
import { ClearDialog } from "../panels/ClearDialog";
import { fmt, fmtRate } from "./format";
import { ResourceStats } from "./ResourceStats";

interface Props {
  live: LiveState;
  /** Totals for the map on screen (live, or the past moment picked). */
  totals: Totals;
  speciesCount: number;
  /** True while showing a past moment: figures that only make sense live show a dash. */
  viewing: boolean;
  behind: boolean;
  /** How fast the scenario player is sending while it runs, otherwise null. */
  sending: number | null;
  clearing: boolean;
  confirming: boolean;
  liveSpecies: { name: string; sightings: number }[];
  onConfirm: () => void;
  onCancel: () => void;
  onClear: (retain: string[]) => void;
}

/** The top bar: title, connection state, the main numbers, CPU/memory, and the Clear button. */
export function AppHeader({ live, totals, speciesCount, viewing, behind, sending, clearing,
  confirming, liveSpecies, onConfirm, onCancel, onClear }: Props) {
  const processed = live.pipeline?.processedPerSecond ?? 0;
  const backlog = live.pipeline?.backlog ?? null;
  const pct = sending ? Math.round((processed / sending) * 100) : null;
  const totalHours = totals.minutes / 60;
  return (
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
        <div><dt>Sightings</dt><dd>{fmt.format(totals.sightings)}</dd></div>
        <div><dt>Birds</dt><dd>{fmt.format(totals.birds)}</dd></div>
        <div><dt>Species</dt><dd>{fmt.format(speciesCount)}</dd></div>
        <div><dt>Observer hours</dt><dd>{fmt.format(Math.round(totalHours))}</dd></div>
        <div title="Sightings counted per second, averaged over 5 s (measured on the server)">
          <dt>Processed</dt>
          <dd>{viewing ? "–" : fmtRate.format(processed)}<small>/s</small></dd>
          {!viewing && sending !== null && (
            <small className="stat-sub">
              sightings · of {fmtRate.format(sending)}/s sent{pct === null ? "" : ` · ${pct}%`}
            </small>
          )}
        </div>
        <div title="Messages in Kafka the aggregators haven't processed yet, on all four input topics: sightings, checklists, tracks, zones (consumer lag)">
          <dt>Backlog</dt>
          <dd className={behind ? "warn" : undefined}>
            {viewing || backlog === null ? "–" : fmt.format(backlog)}
          </dd>
          {!viewing && behind && <small className="stat-sub warn">falling behind</small>}
        </div>
        <ResourceStats r={live.resources} />
      </dl>

      <div className="actions">
        <button className="danger-outline" disabled={clearing} onClick={onConfirm}>
          {clearing ? "Clearing…" : "Clear…"}
        </button>
        {confirming && <ClearDialog species={liveSpecies} onCancel={onCancel} onClear={onClear} />}
      </div>
    </header>
  );
}
