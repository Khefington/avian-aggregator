package io.avian.view.payload;

import io.avian.common.model.CellCount;
import io.avian.common.model.EffortCount;
import java.util.Collection;

/** The map at a past moment, from the history store. */
public record HistoricalMap(long atMs, long generation, long currentGeneration, boolean archived,
    Long generationStartedAtMs, Totals totals, Collection<CellCount> cells,
    Collection<EffortCount> effort) {}
