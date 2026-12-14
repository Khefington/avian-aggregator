package io.avian.common.model;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * One record on avian.history. There are four kinds:
 *
 * - SIGHTINGS: the totals for one hexagon and species in one 10-second bucket of one generation.
 *   These are full totals, not additions, so receiving one twice does no harm.
 * - EFFORT: the same, for effort in one hexagon.
 * - RESET: a new generation started at this moment (when the Clear marker arrived).
 * - CARRY: totals that a Clear retained and carried into the new generation. Replaying history
 *   starts from these.
 *
 * History goes by arrival time: a record's bucket is the moment it was read in, so going back to
 * 9:15 pm shows the map as it looked on screen at 9:15 pm.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record HistoryEvent(HistoryEventType type, long gen, Long bucketMs, String cell, String species,
    Long sightings, Long birds, Long checklists, Long minutes, Long atMs) {

  public static HistoryEvent sightings(long gen, long bucketMs, String cell, String species,
      long sightings, long birds) {
    return new HistoryEvent(HistoryEventType.SIGHTINGS, gen, bucketMs, cell, species, sightings, birds, null,
        null, null);
  }

  public static HistoryEvent effort(long gen, long bucketMs, String cell, long checklists,
      long minutes) {
    return new HistoryEvent(HistoryEventType.EFFORT, gen, bucketMs, cell, null, null, null, checklists, minutes,
        null);
  }

  public static HistoryEvent reset(long gen, long atMs) {
    return new HistoryEvent(HistoryEventType.RESET, gen, null, null, null, null, null, null, null, atMs);
  }

  public static HistoryEvent carry(long gen, String cell, String species, long sightings,
      long birds, long atMs) {
    return new HistoryEvent(HistoryEventType.CARRY, gen, null, cell, species, sightings, birds, null, null,
        atMs);
  }

  public String key() {
    return switch (type) {
      case SIGHTINGS -> gen + "|" + bucketMs + "|" + cell + "|" + species;
      case EFFORT -> gen + "|" + bucketMs + "|" + cell + "|";
      case RESET -> "reset|" + gen;
      case CARRY -> "carry|" + gen + "|" + cell + "|" + species;
    };
  }
}
