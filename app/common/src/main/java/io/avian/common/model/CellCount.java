package io.avian.common.model;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * The running totals for one species in one hexagon.
 *
 * @param sightings how many sighting records
 * @param birds how many birds those records saw in all
 * @param lastObservedAtMs the latest time a bird was seen (ms since 1970)
 * @param sightingsSinceClear empty unless a Clear retained this species; then the sightings counted
 *   since that Clear. Needed because effort starts again at every Clear, and "birds per hour of
 *   looking" must compare the same period.
 * @param birdsSinceClear like sightingsSinceClear, but for birds
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record CellCount(String cell, String species, long sightings, long birds,
    long lastObservedAtMs, Long sightingsSinceClear, Long birdsSinceClear) {

  public CellCount(String cell, String species, long sightings, long birds, long lastObservedAtMs) {
    this(cell, species, sightings, birds, lastObservedAtMs, null, null);
  }

  public static CellCount first(Sighting s) {
    return new CellCount(s.cell(), s.species(), 1, s.count(), s.observedAtMs());
  }

  public CellCount plus(Sighting s) {
    return new CellCount(cell, species, sightings + 1, birds + s.count(),
        Math.max(lastObservedAtMs, s.observedAtMs()),
        sightingsSinceClear == null ? null : sightingsSinceClear + 1,
        birdsSinceClear == null ? null : birdsSinceClear + s.count());
  }

  /**
   * The same totals carried into a new generation by a Clear: the "since Clear" counters start
   * again at zero.
   */
  public CellCount carriedThroughClear() {
    return new CellCount(cell, species, sightings, birds, lastObservedAtMs, 0L, 0L);
  }

  /** Birds counted since the last Clear (all of them, if a Clear never retained this species). */
  public long birdsForEffort() {
    return birdsSinceClear == null ? birds : birdsSinceClear;
  }

  public String key() {
    return AggKey.of(cell, species);
  }
}
