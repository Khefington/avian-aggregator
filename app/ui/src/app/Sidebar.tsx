import type { ReactNode } from "react";

export type SidebarTab = "birds" | "scenario" | "layers";

const TABS: { id: SidebarTab; label: string }[] = [
  { id: "birds", label: "Birds" },
  { id: "scenario", label: "Scenario" },
  { id: "layers", label: "Layers" },
];

/**
 * The left-hand panel: Birds, Scenario or Layers, one at a time, picked with the tabs at the top.
 */
export function Sidebar({ tab, onTab, panels }: { tab: SidebarTab; onTab: (t: SidebarTab) => void;
  panels: Record<SidebarTab, ReactNode> }) {
  return (
    <aside className="sidebar">
      <div className="segmented full tabs" role="tablist" aria-label="Side panel">
        {TABS.map((t) => (
          <button key={t.id} role="tab" id={`tab-${t.id}`} aria-selected={tab === t.id}
            aria-pressed={tab === t.id} aria-controls={`panel-${t.id}`} onClick={() => onTab(t.id)}>
            {t.label}
          </button>
        ))}
      </div>
      <div role="tabpanel" id={`panel-${tab}`} aria-labelledby={`tab-${tab}`}>{panels[tab]}</div>
    </aside>
  );
}
