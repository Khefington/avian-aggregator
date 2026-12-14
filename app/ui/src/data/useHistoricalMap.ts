import { useEffect, useState } from "react";
import type { HistoricalMap } from "./types";

/**
 * Loads the map at a past moment. Waits a moment after the slider stops moving, so dragging doesn't
 * flood the server.
 */
export function useHistoricalMap(at: number | null) {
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
        // a newer request replaced this one
      }
    }, 120);
    return () => {
      clearTimeout(id);
      ctrl.abort();
    };
  }, [at]);
  return map;
}
