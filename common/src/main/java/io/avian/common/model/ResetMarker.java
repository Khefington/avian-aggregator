package io.avian.common.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * A request to return the app to "no sightings reported", optionally keeping some species.
 *
 * <p>The marker is written to <em>every</em> partition of every resettable raw topic in one
 * transaction. Each aggregator task clears its state when the marker reaches it, so the cut is
 * defined by the marker's position in each partition, not by any clock. {@code resetId} is the
 * request time in epoch millis: a human-readable label, not an ordering mechanism.
 *
 * @param retainSpecies species the Clear does not touch: their counts, history, tracks and any of
 *     their data still in flight carry on as if no Clear happened. Empty or null means clear all.
 *     Observer effort is never retained (it is per cell, not per species).
 */
@JsonInclude(JsonInclude.Include.NON_EMPTY)
public record ResetMarker(long resetId, String requestedBy, int partitionCount,
    List<String> retainSpecies) {

  public ResetMarker {
    retainSpecies = retainSpecies == null ? List.of()
        : List.copyOf(new TreeSet<>(retainSpecies.stream()
            .filter(s -> s != null && !s.isBlank()).map(String::trim).toList()));
  }

  public ResetMarker(long resetId, String requestedBy, int partitionCount) {
    this(resetId, requestedBy, partitionCount, List.of());
  }

  public boolean retains(String species) {
    return species != null && retainSpecies.contains(species);
  }

  public Set<String> retained() {
    return Set.copyOf(retainSpecies);
  }
}
