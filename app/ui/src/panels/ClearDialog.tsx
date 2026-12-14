import { useMemo, useState } from "react";

interface Props {
  /** Species on the map now, most sightings first. */
  species: { name: string; sightings: number }[];
  onCancel: () => void;
  onClear: (retain: string[]) => void;
}

const fmt = new Intl.NumberFormat();

/**
 * Asks to confirm a Clear, and lets the user retain some species. Retained species aren't touched
 * by the Clear: their totals, history, tracks and anything of theirs still on the way carry on.
 * Effort is always cleared, so their birds per hour starts again.
 */
export function ClearDialog({ species, onCancel, onClear }: Props) {
  const [keep, setKeep] = useState<Set<string>>(new Set());
  const [filter, setFilter] = useState("");
  const shown = useMemo(
    () => species.filter((s) => s.name.toLowerCase().includes(filter.trim().toLowerCase())),
    [species, filter],
  );
  const toggle = (name: string) =>
    setKeep((prev) => {
      const next = new Set(prev);
      if (next.has(name)) next.delete(name);
      else next.add(name);
      return next;
    });

  return (
    <div className="clear-dialog" role="dialog" aria-label="Clear the map">
      <p className="clear-title">Clear the map for everyone?</p>
      <p className="hint-text">Tick species to keep. Kept species are untouched; everything else,
        and all observer effort, is cleared.</p>
      {species.length > 8 && (
        <input className="clear-filter" placeholder="Filter species" value={filter}
          onChange={(e) => setFilter(e.target.value)} aria-label="Filter species" />
      )}
      <ul className="clear-list">
        {shown.map((s) => (
          <li key={s.name}>
            <label>
              <input type="checkbox" checked={keep.has(s.name)} onChange={() => toggle(s.name)} />
              <span>{s.name}</span>
              <small>{fmt.format(s.sightings)}</small>
            </label>
          </li>
        ))}
        {species.length === 0 && <li className="hint-text">Nothing on the map yet.</li>}
      </ul>
      <div className="clear-actions">
        <button className="ghost" onClick={onCancel}>Cancel</button>
        <button className="danger" onClick={() => onClear([...keep].sort())}>
          {keep.size === 0 ? "Clear everything" : `Clear, keep ${keep.size} species`}
        </button>
      </div>
    </div>
  );
}
