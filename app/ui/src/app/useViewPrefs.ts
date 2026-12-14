import { useState } from "react";
import type { Detail, Layers } from "../globe/globeTypes";
import { loadPref, savePref } from "./prefs";
import type { SidebarTab } from "./Sidebar";

const ALL_LAYERS: Layers = { hexes: true, tracks: true, flyway: true, hpai: true, sanctuary: true };

/**
 * The view choices this browser remembers: 2D or 3D, globe layers, how the globe is drawn, and the
 * open panel.
 */
export function useViewPrefs() {
  const [view3d, setView3d] = useState<boolean>(() => loadPref("avian.view3d", false));
  const [layers, setLayersState] = useState<Layers>(() => loadPref("avian.layers", ALL_LAYERS));
  const [detail, setDetailState] = useState<Detail>(() => loadPref("avian.detail", "auto" as Detail));
  const [tab, setTabState] = useState<SidebarTab>(() => loadPref("avian.tab", "birds" as SidebarTab));
  return {
    view3d,
    toggle3d: (on: boolean) => { setView3d(on); savePref("avian.view3d", on); },
    layers,
    setLayers: (l: Layers) => { setLayersState(l); savePref("avian.layers", l); },
    detail,
    setDetail: (d: Detail) => { setDetailState(d); savePref("avian.detail", d); },
    tab,
    setTab: (t: SidebarTab) => { setTabState(t); savePref("avian.tab", t); },
  };
}
