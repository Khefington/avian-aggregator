package io.avian.view.payload;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

/**
 * How far the latest Clear has got: its id, and how many lanes have applied it out of how many.
 *
 * @param retainSpecies the species the current Clear kept (empty if it cleared everything)
 */
public record ResetStatus(long resetId, int partitionsReset, int partitionCount,
    java.util.List<String> retainSpecies) {
  @JsonProperty("complete")
  public boolean complete() {
    return resetId == 0 || partitionsReset == partitionCount;
  }
}
