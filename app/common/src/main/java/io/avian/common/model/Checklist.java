package io.avian.common.model;

/**
 * One birding checklist: someone looked for birds at one place for a while. This is the effort that
 * "birds per hour of looking" divides by.
 *
 * @param durationMinutes how long they looked
 * @param cell the hexagon the checklist is in, worked out when it is read
 */
public record Checklist(
    String checklistId,
    String observerId,
    double latitude,
    double longitude,
    long startedAtMs,
    int durationMinutes,
    String cell) {

  /** Effort is added up per hexagon, so the hexagon alone is the key. */
  public String key() {
    return cell;
  }
}
