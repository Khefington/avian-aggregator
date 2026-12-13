package io.avian.view.payload;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

/** @param retainSpecies species the current Clear kept (empty: it cleared everything) */
public record ResetStatus(long resetId, int partitionsReset, int partitionCount,
    java.util.List<String> retainSpecies) {
  @JsonProperty("complete")
  public boolean complete() {
    return resetId == 0 || partitionsReset == partitionCount;
  }
}
