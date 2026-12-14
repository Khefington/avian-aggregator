package io.avian.common.model;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * One record on an aggregate topic (a current total). Which field is filled depends on the topic:
 *
 * - avian.sightings.agg, key "hexagon|species", type COUNT: the current sighting totals
 * - avian.effort.agg, key "hexagon", type EFFORT: the current effort totals
 * - avian.tracks.agg, key "tag id", type TRACK: a tagged bird's track and planned route
 * - avian.zones.agg, key "zone id", type ZONE: a zone the scenario player published
 * - an empty record (tombstone): the key was removed by a Clear
 * - key "__reset__|partition", type RESET: that partition has finished applying a Clear
 *
 * @param generation the generation (clear id, 0 before any clear) the total was counted in; carried
 *   totals have the new generation. Views use it to hide out-of-date totals the moment a clear is
 *   committed, without waiting for each partition to reach its clear marker (see ClearFilter).
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record AggEvent(AggEventType type, CellCount count, EffortCount effort, Long resetId,
    Integer partition, Integer clearedKeys, Track track, Zone zone, Long generation) {

  public static AggEvent count(CellCount count) {
    return new AggEvent(AggEventType.COUNT, count, null, null, null, null, null, null, null);
  }

  public static AggEvent effort(EffortCount effort) {
    return new AggEvent(AggEventType.EFFORT, null, effort, null, null, null, null, null, null);
  }

  public static AggEvent track(Track track) {
    return new AggEvent(AggEventType.TRACK, null, null, null, null, null, track, null, null);
  }

  public static AggEvent zone(Zone zone) {
    return new AggEvent(AggEventType.ZONE, null, null, null, null, null, null, zone, null);
  }

  public static AggEvent reset(long resetId, int partition, int clearedKeys) {
    return new AggEvent(AggEventType.RESET, null, null, resetId, partition, clearedKeys, null,
        null, null);
  }

  /** The same record, stamped with the generation its total was counted in. */
  public AggEvent inGeneration(long gen) {
    return new AggEvent(type, count, effort, resetId, partition, clearedKeys, track, zone, gen);
  }

  public static String resetKey(int partition) {
    return AggKey.RESET_PREFIX + AggKey.SEPARATOR + partition;
  }
}
