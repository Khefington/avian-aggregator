package io.avian.common.model;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * Envelope for the aggregate topics.
 *
 * <ul>
 *   <li>{@code avian.sightings.agg}, key {@code cell|species}, type COUNT: latest totals
 *   <li>{@code avian.effort.agg}, key {@code cell}, type EFFORT: latest effort totals
 *   <li>{@code avian.tracks.agg}, key {@code tagId}, type TRACK: a tagged bird's recent path
 *   <li>null value: tombstone, the key was cleared by a reset
 *   <li>key {@code __reset__|<partition>}, type RESET: a raw partition finished applying a reset
 * </ul>
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record AggEvent(Type type, CellCount count, EffortCount effort, Long resetId,
    Integer partition, Integer clearedKeys, Track track) {

  public enum Type {
    COUNT,
    EFFORT,
    RESET,
    TRACK
  }

  public static AggEvent count(CellCount count) {
    return new AggEvent(Type.COUNT, count, null, null, null, null, null);
  }

  public static AggEvent effort(EffortCount effort) {
    return new AggEvent(Type.EFFORT, null, effort, null, null, null, null);
  }

  public static AggEvent track(Track track) {
    return new AggEvent(Type.TRACK, null, null, null, null, null, track);
  }

  public static AggEvent reset(long resetId, int partition, int clearedKeys) {
    return new AggEvent(Type.RESET, null, null, resetId, partition, clearedKeys, null);
  }

  public static String resetKey(int partition) {
    return AggKey.RESET_PREFIX + AggKey.SEPARATOR + partition;
  }
}
