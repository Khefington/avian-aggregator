import type { SpeciesTotal } from "../data/aggregate";
import type { Metric } from "../data/types";
import { fmt, fmt1 } from "./format";

interface Props {
  speciesTotals: SpeciesTotal[];
  metric: Metric;
  species: string | null;
  onSpecies: (s: string | null) => void;
}

/**
 * The ranked list of species. Picking one shows only that species on the map; picking it again
 * shows all.
 */
export function SpeciesList({ speciesTotals, metric, species, onSpecies }: Props) {
  const maxSpecies = speciesTotals[0]?.value ?? 0;
  const showValue = (v: number) => (metric === "perHour" ? fmt1.format(v) : fmt.format(v));
  return (
    <section className="species-panel">
      <h2>By species</h2>
      <p className="sub">
        {metric === "perHour" ? "Birds per hour of looking, nationwide"
          : metric === "birds" ? "Birds counted" : "Sightings reported"}. Select one to filter the map.
      </p>
      <ol className="species">
        {speciesTotals.map((s) => (
          <li key={s.name}>
            <button aria-pressed={species === s.name}
              onClick={() => onSpecies(species === s.name ? null : s.name)}>
              <span className="name">{s.name}</span>
              <span className="value">{showValue(s.value)}</span>
              <span className="bar" aria-hidden>
                <span style={{ width: `${maxSpecies ? (s.value / maxSpecies) * 100 : 0}%` }} />
              </span>
            </button>
          </li>
        ))}
        {speciesTotals.length === 0 && <li className="none">Nothing yet</li>}
      </ol>
    </section>
  );
}
