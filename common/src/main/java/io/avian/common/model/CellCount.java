package io.avian.common.model;

import com.fasterxml.jackson.annotation.JsonInclude;

/**
 * Running totals for one {@code (h3cell, species)} pair.
 *
 * @param sightings number of sighting reports
 * @param birds sum of the per-sighting bird counts
 * @param lastObservedAtMs latest observation time seen, epoch millis
 * @param sightingsSinceClear null unless this species was retained through a Clear; then the
 *     sightings counted since that Clear (so "birds per hour of looking" divides like by like:
 *     observer effort restarts at every Clear)
 * @param birdsSinceClear as {@code sightingsSinceClear}, for birds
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

  /** The same totals carried through a Clear: the since-Clear counters restart at zero. */
  public CellCount carriedThroughClear() {
    return new CellCount(cell, species, sightings, birds, lastObservedAtMs, 0L, 0L);
  }

  /** Birds counted since the last Clear (all of them, if the species was never retained). */
  public long birdsForEffort() {
    return birdsSinceClear == null ? birds : birdsSinceClear;
  }

  public String key() {
    return AggKey.of(cell, species);
  }
}
