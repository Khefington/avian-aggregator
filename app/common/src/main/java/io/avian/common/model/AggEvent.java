package io.avian.common.model;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * Envelope for the aggregate topics.
 *
 * <ul>
 *   <li>{@code avian.sightings.agg}, key {@code cell|species}, type COUNT: latest totals
 *   <li>{@code avian.effort.agg}, key {@code cell}, type EFFORT: latest effort totals
 *   <li>{@code avian.tracks.agg}, key {@code tagId}, type TRACK: a tagged bird's path and route
 *   <li>{@code avian.zones.agg}, key {@code zoneId}, type ZONE: a zone the scenario player published
 *   <li>null value: tombstone, the key was cleared by a reset
 *   <li>key {@code __reset__|<partition>}, type RESET: a raw partition finished applying a reset
 * </ul>
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record AggEvent(AggEventType type, CellCount count, EffortCount effort, Long resetId,
    Integer partition, Integer clearedKeys, Track track, Zone zone) {

  public static AggEvent count(CellCount count) {
    return new AggEvent(AggEventType.COUNT, count, null, null, null, null, null, null);
  }

  public static AggEvent effort(EffortCount effort) {
    return new AggEvent(AggEventType.EFFORT, null, effort, null, null, null, null, null);
  }

  public static AggEvent track(Track track) {
    return new AggEvent(AggEventType.TRACK, null, null, null, null, null, track, null);
  }

  public static AggEvent zone(Zone zone) {
    return new AggEvent(AggEventType.ZONE, null, null, null, null, null, null, zone);
  }

  public static AggEvent reset(long resetId, int partition, int clearedKeys) {
    return new AggEvent(AggEventType.RESET, null, null, resetId, partition, clearedKeys, null,
        null);
  }

  public static String resetKey(int partition) {
    return AggKey.RESET_PREFIX + AggKey.SEPARATOR + partition;
  }
}
