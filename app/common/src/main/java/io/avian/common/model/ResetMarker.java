package io.avian.common.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.List;
import java.util.Set;
import java.util.TreeSet;

/**
 * A Clear: a request to wipe the map, optionally keeping some species. The marker is written into
 * every partition of every raw topic in one transaction. Each aggregator partition wipes its totals
 * when the marker reaches it, so what counts as "before" and "after" the Clear is decided by where
 * the marker sits in each partition, not by any clock.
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
