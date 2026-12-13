package io.avian.common.model;

/**
 * One birding checklist: an observer looked for birds at a place for a while. This is the effort
 * that "birds per hour of looking" divides by.
 *
 * @param durationMinutes time spent looking
 * @param cell H3 cell address at the configured resolution, computed at ingest
 */
public record Checklist(
    String checklistId,
    String observerId,
    double latitude,
    double longitude,
    long startedAtMs,
    int durationMinutes,
    String cell) {

  /** Effort is aggregated per hexagon, so the cell alone is the key. */
  public String key() {
    return cell;
  }
}
