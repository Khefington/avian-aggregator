import { useEffect, useRef, useState } from "react";
import type { Pipeline } from "./types";

/**
 * True when the backlog is meaningfully larger than it was ~10 s ago: the input is arriving faster
 * than the cluster processes it. A single number can't say that; its direction can.
 */
export function useFallingBehind(pipeline: Pipeline | null): boolean {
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
