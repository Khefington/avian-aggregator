import { useCallback, useEffect, useState } from "react";
import type { ScenarioStatus } from "./types";

export interface ScenarioState {
  status: ScenarioStatus | null;
  error: string | null;
  /** Replace the status right away (after start/stop) instead of waiting for the next poll. */
  setStatus: (s: ScenarioStatus) => void;
  setError: (e: string | null) => void;
}

/** One poll of /api/scenario per second, shared by the header and the scenario panel. */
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
