package io.avian.common.csv;

import io.avian.common.model.Checklist;

/**
 * The result of reading one checklist row: either a checklist, or the reason the row was rejected.
 */
public record ChecklistParseResult(Checklist checklist, String reason) {
  public boolean accepted() {
    return checklist != null;
  }
}
