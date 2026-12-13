package io.avian.common.csv;

import io.avian.common.model.Checklist;

/** Parse outcome: exactly one of checklist / reason is set. */
public record ChecklistParseResult(Checklist checklist, String reason) {
  public boolean accepted() {
    return checklist != null;
  }
}
