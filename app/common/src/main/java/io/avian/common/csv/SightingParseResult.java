package io.avian.common.csv;

import io.avian.common.model.Sighting;

/** Parse outcome: exactly one of sighting / reason is set. */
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
