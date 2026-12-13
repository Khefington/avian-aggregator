package io.avian.common.csv;

import io.avian.common.model.Fix;

/** Parse outcome: exactly one of fix / reason is set. */
public record FixParseResult(Fix fix, String reason) {
  public boolean accepted() {
    return fix != null;
  }

  static FixParseResult reject(String reason) {
    return new FixParseResult(null, reason);
  }
}
