package io.avian.common.sim;

import io.avian.common.csv.SightingParser;

/** One sighting, as written to a CSV file. */
public record SightingRow(String sightingId, String speciesText, String lat, String lon,
    long observedAtMs, int count, String observerId) {
  public String normalizedSpecies() {
    return SightingParser.normalizeSpecies(speciesText);
  }
}
