package io.avian.common.csv;

import io.avian.common.model.Sighting;

/**
 * The result of reading one sighting row: either a sighting, or the reason the row was rejected.
 */
public record SightingParseResult(Sighting sighting, String reason) {
  static SightingParseResult ok(Sighting s) {
    return new SightingParseResult(s, null);
  }

  static SightingParseResult reject(String reason) {
    return new SightingParseResult(null, reason);
  }

  public boolean accepted() {
    return sighting != null;
  }
}
