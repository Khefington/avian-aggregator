import type { HistoricalMap, ResetStatus } from "../data/types";
import { clock } from "./format";

interface Props {
  reset: ResetStatus;
  resetError: string | null;
  /** The past moment picked on the history slider, or null when live. */
  historyAt: number | null;
  history: HistoricalMap | null;
  onBackToLive: () => void;
}

/**
 * Messages under the top bar: aggregators still applying a Clear, a Clear that failed, or "viewing a
 * past moment".
 */
export function StatusBanners({ reset, resetError, historyAt, history, onBackToLive }: Props) {
  return (
    <>
      {!reset.complete && (
        <div className="banner" role="status"
          title="The map was cleared as soon as the Clear was committed. Each aggregator partition is now applying its clear marker; anything it sends from before the Clear is ignored.">
          Map cleared · aggregators catching up: {reset.partitionsReset} of {reset.partitionCount} partitions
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
          <button className="ghost" onClick={onBackToLive}>Back to live</button>
        </div>
      )}
    </>
  );
}
