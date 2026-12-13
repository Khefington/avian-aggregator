package io.avian.ingest.scenario;

import java.util.List;

/**
 * @param autoResetAtSeconds Clear the map this many seconds into the run (null: never)
 * @param retainSpecies species that auto-reset keeps
 * @param stragglers how many old-generation sightings to inject around the auto-reset (KAFKA
 *     mode: half in a transaction left open across it, half sent after it); default 500
 */
public record StartRequest(String mode, Integer rate, Integer durationSeconds, Long seed,
    Integer autoResetAtSeconds, List<String> retainSpecies, Integer stragglers,
    Integer fixesPerSecond, Integer tags) {
  public StartRequest(String mode, Integer rate, Integer durationSeconds, Long seed) {
    this(mode, rate, durationSeconds, seed, null, null, null, null, null);
  }
}
