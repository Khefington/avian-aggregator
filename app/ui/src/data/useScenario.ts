import { useCallback, useEffect, useState } from "react";
import type { ScenarioStatus } from "./types";

export interface ScenarioState {
  status: ScenarioStatus | null;
  error: string | null;
  /**
   * Replace the status straight away (after start or stop) instead of waiting for the next check.
   */
  setStatus: (s: ScenarioStatus) => void;
  setError: (e: string | null) => void;
}

/**
 * Checks the scenario player's status once a second; the header and the scenario panel share it.
 */
export function useScenario(): ScenarioState {
  const [status, setStatusState] = useState<ScenarioStatus | null>(null);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let stop = false;
    const poll = async () => {
      try {
        const r = await fetch("/api/scenario");
        const body = (await r.json()) as ScenarioStatus;
        if (!stop) {
          setStatusState(body);
          setError(r.ok ? null : body.error ?? `HTTP ${r.status}`);
        }
      } catch {
        if (!stop) setError("Scenario service unreachable");
      }
    };
    poll();
    const id = setInterval(poll, 1000);
    return () => {
      stop = true;
      clearInterval(id);
    };
  }, []);

  const setStatus = useCallback((s: ScenarioStatus) => setStatusState(s), []);
  return { status, error, setStatus, setError };
}
