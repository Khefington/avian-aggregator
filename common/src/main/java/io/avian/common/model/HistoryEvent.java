package io.avian.common.model;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * Records on {@code avian.history}.
 *
 * <ul>
 *   <li>SIGHTINGS: totals for one (generation, 10 s bucket, cell, species): absolute, so re-delivery
 *       is an idempotent upsert
 *   <li>EFFORT: totals for one (generation, bucket, cell)
 *   <li>RESET: generation {@code gen} started at {@code atMs} (arrival time of the marker)
 *   <li>CARRY: totals for one (cell, species) that a Clear retained into generation {@code gen};
 *       the map at any time in {@code gen} starts from these. Absolute, so re-delivery is an upsert
 * </ul>
 *
 * <p>History is by <em>arrival time</em>: the bucket is the Kafka timestamp the data was ingested
 * with, so scrubbing to 9:15 pm shows the map as it looked on screen at 9:15 pm.
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record HistoryEvent(Type type, long gen, Long bucketMs, String cell, String species,
    Long sightings, Long birds, Long checklists, Long minutes, Long atMs) {

  public enum Type {
    SIGHTINGS,
    EFFORT,
    RESET,
    CARRY
  }

  public static HistoryEvent sightings(long gen, long bucketMs, String cell, String species,
      long sightings, long birds) {
    return new HistoryEvent(Type.SIGHTINGS, gen, bucketMs, cell, species, sightings, birds, null,
        null, null);
  }

  public static HistoryEvent effort(long gen, long bucketMs, String cell, long checklists,
      long minutes) {
    return new HistoryEvent(Type.EFFORT, gen, bucketMs, cell, null, null, null, checklists, minutes,
        null);
  }

  public static HistoryEvent reset(long gen, long atMs) {
    return new HistoryEvent(Type.RESET, gen, null, null, null, null, null, null, null, atMs);
  }

  public static HistoryEvent carry(long gen, String cell, String species, long sightings,
      long birds, long atMs) {
    return new HistoryEvent(Type.CARRY, gen, null, cell, species, sightings, birds, null, null,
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
