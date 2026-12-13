import { useEffect, useState } from "react";
import type { HistoricalMap } from "./types";

/** Loads the map at a past moment; debounced so dragging the scrubber doesn't flood the server. */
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
