import type { Scene } from "@cesium/engine";
import { useEffect, useRef } from "react";
import { useCesium } from "./cesiumContext";
import type { GlobeProps, Profile } from "./globeTypes";
import type { RendererInfo } from "./renderer";

/** Reports which renderer and detail level are in use, and how long the last frame took to draw. */
export function FrameMeter({ renderer, profile, hexes, tracks, onInfo }: { renderer: RendererInfo;
  profile: Profile; hexes: number; tracks: number; onInfo: GlobeProps["onInfo"] }) {
  const { scene } = useCesium();
  const last = useRef<number | null>(null);
  useEffect(() => {
    if (!scene) return;
    let start = 0;
    const pre = () => { start = performance.now(); };
    const post = () => { last.current = performance.now() - start; };
    const rmPre = (scene as Scene).preRender.addEventListener(pre);
    const rmPost = (scene as Scene).postRender.addEventListener(post);
    const id = window.setInterval(() => onInfo({ renderer, profile: profile.name, hexes, tracks,
      lastFrameMs: last.current }), 1000);
    return () => { rmPre(); rmPost(); window.clearInterval(id); };
  }, [scene, renderer, profile, hexes, tracks, onInfo]);
  return null;
}
