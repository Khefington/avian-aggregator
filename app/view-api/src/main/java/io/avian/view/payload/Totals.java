package io.avian.view.payload;

import io.avian.common.model.CellCount;
import io.avian.common.model.EffortCount;
import java.util.Collection;

/** Map-wide totals: sightings, birds, hexagon/species keys, checklists and minutes of effort. */
public record Totals(long sightings, long birds, int keys, long checklists, long minutes) {
  public static Totals of(Collection<CellCount> cells, Collection<EffortCount> effort) {
    long s = 0;
    long b = 0;
    for (CellCount c : cells) {
      s += c.sightings();
      b += c.birds();
    }
    long cl = 0;
    long m = 0;
    for (EffortCount e : effort) {
      cl += e.checklists();
      m += e.minutes();
    }
    return new Totals(s, b, cells.size(), cl, m);
  }
}
