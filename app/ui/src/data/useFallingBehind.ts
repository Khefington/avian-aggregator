import { useEffect, useRef, useState } from "react";
import type { Pipeline } from "./types";

/**
 * True when the backlog is clearly bigger than it was about 10 seconds ago, meaning records arrive
 * faster than they are counted. One backlog number can't tell you that; whether it is growing can.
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
