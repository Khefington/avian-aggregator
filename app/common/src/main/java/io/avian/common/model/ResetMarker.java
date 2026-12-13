package io.avian.common.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * A request to return the app to "no sightings reported", optionally keeping some species.
 *
 * The marker is written to every partition of every resettable raw topic in one
 * transaction. Each aggregator task clears its state when the marker reaches it, so the cut is
 * defined by the marker's position in each partition, not by any clock.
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
