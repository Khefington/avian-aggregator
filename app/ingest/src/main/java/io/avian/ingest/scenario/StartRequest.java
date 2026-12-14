package io.avian.ingest.scenario;

import java.util.List;

/**
 * What the browser sends to start a run. Anything left out gets a default (see RunSettings).
 *
 * @param autoResetAtSeconds Clear the map this many seconds into the run (null: never)
 * @param retainSpecies the species the automatic Clear retains
 * @param stragglers how many sightings from the old generation to send around the automatic Clear
 *   (KAFKA mode: half in a transaction kept open across it, half sent after it); 500 if not given
 */
public record StartRequest(String mode, Integer rate, Integer durationSeconds, Long seed,
    Integer autoResetAtSeconds, List<String> retainSpecies, Integer stragglers,
    Integer fixesPerSecond, Integer tags) {
  public StartRequest(String mode, Integer rate, Integer durationSeconds, Long seed) {
    this(mode, rate, durationSeconds, seed, null, null, null, null, null);
  }
}
