package io.avian.common.sim;

import io.avian.common.csv.SightingParser;

/** One sighting row, as written to CSV. */
public record SightingRow(String sightingId, String speciesText, String lat, String lon,
    long observedAtMs, int count, String observerId) {
  public String normalizedSpecies() {
    return SightingParser.normalizeSpecies(speciesText);
  }
}
