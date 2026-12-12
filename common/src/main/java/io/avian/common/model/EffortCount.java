package io.avian.common.model;

/** Running effort totals for one H3 cell. */
public record EffortCount(String cell, long checklists, long minutes) {

  public static EffortCount first(Checklist c) {
    return new EffortCount(c.cell(), 1, c.durationMinutes());
  }

  public EffortCount plus(Checklist c) {
    return new EffortCount(cell, checklists + 1, minutes + c.durationMinutes());
  }
}
