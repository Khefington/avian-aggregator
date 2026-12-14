import { ScreenSpaceEventHandler, ScreenSpaceEventType } from "@cesium/engine";
import { useEffect, useState } from "react";
import { hexName } from "../map/hexName";
import { useCesium } from "./cesiumContext";
import { trackText } from "./trackText";

/** Click a hexagon, a track or a zone to see a one-line description of it. */
export function Picker() {
  const { scene, cesiumWidget } = useCesium();
  const [info, setInfo] = useState<{ x: number; y: number; text: string } | null>(null);
  useEffect(() => {
    if (!scene || !cesiumWidget) return;
    const h = new ScreenSpaceEventHandler(scene.canvas);
    h.setInputAction((e: { position: { x: number; y: number } }) => {
      const picked = scene.pick(e.position as never);
      const id = picked?.id;
      let text: string | null = null;
      if (id && typeof id === "object" && "kind" in id) {
        if (id.kind === "hex") text = `Hexagon ${hexName(id.cell)}: ${Math.round(id.value * 10) / 10} (${id.sightings} sightings)`;
        if (id.kind === "track") text = trackText(id);
      } else if (id && typeof id === "object" && "name" in id) {
        text = `${id.name}`;
      }
      setInfo(text ? { x: e.position.x, y: e.position.y, text } : null);
    }, ScreenSpaceEventType.LEFT_CLICK);
    return () => h.destroy();
  }, [scene, cesiumWidget]);
  if (!info) return null;
  return <div className="globe-pick" style={{ left: info.x + 12, top: info.y + 12 }}>{info.text}</div>;
}
