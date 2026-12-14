package io.avian.common.csv;

import io.avian.common.model.Fix;

/** The result of reading one GPS row: either a fix, or the reason the row was rejected. */
public record FixParseResult(Fix fix, String reason) {
  public boolean accepted() {
    return fix != null;
  }

  static FixParseResult reject(String reason) {
    return new FixParseResult(null, reason);
  }
}
