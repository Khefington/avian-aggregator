package io.avian.common.sim;

import io.avian.common.csv.SightingParser;

/** One GPS fix, as written to a CSV file. */
public record FixRow(String tagId, String species, String lat, String lon, long fixedAtMs) {
  public String normalizedSpecies() {
    return SightingParser.normalizeSpecies(species);
  }
}
