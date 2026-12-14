package io.avian.ingest.scenario;

import java.util.Locale;
import java.util.Set;

/** A start request with the defaults filled in and every value checked. */
record RunSettings(ScenarioMode mode, int rate, Integer durationSeconds, long seed,
    Integer autoResetAtSeconds, Set<String> retain, int stragglers, int fixesPerSecond,
    int tags) {

  /** The highest sighting rate the player accepts (per second). */
  static final int MAX_RATE = 50_000;

  /**
   * @throws IllegalArgumentException naming the first value out of range
   */
  static RunSettings of(StartRequest req) {
    ScenarioMode mode = ScenarioMode.valueOf(
        (req.mode() == null ? "KAFKA" : req.mode()).toUpperCase(Locale.ROOT));
    int rate = req.rate() == null ? 1000 : req.rate();
    if (rate < 1 || rate > MAX_RATE) {
      throw new IllegalArgumentException("rate must be 1.." + MAX_RATE + " sightings/s");
    }
    Integer duration = req.durationSeconds();
    if (duration != null && (duration < 1 || duration > 24 * 3600)) {
      throw new IllegalArgumentException("durationSeconds must be 1..86400");
    }
    long seed = req.seed() == null ? System.nanoTime() : req.seed();
    Integer resetAt = req.autoResetAtSeconds();
    if (resetAt != null && (resetAt < 1 || (duration != null && resetAt >= duration))) {
      throw new IllegalArgumentException("autoResetAtSeconds must be >= 1 and before the end");
    }
    int strag = req.stragglers() == null ? 500 : req.stragglers();
    if (strag < 0 || strag > 100_000) {
      throw new IllegalArgumentException("stragglers must be 0..100000");
    }
    // Few birds, about one fix a second each: lines a viewer can follow across the continent.
    int fixRate = req.fixesPerSecond() == null ? 24 : req.fixesPerSecond();
    int tagCount = req.tags() == null ? 24 : req.tags();
    if (fixRate < 0 || fixRate > 5_000 || tagCount < 1 || tagCount > 10_000) {
      throw new IllegalArgumentException("fixesPerSecond must be 0..5000 and tags 1..10000");
    }
    Set<String> retain = req.retainSpecies() == null ? Set.of() : Set.copyOf(req.retainSpecies()
        .stream().filter(x -> x != null && !x.isBlank()).map(String::trim).toList());
    return new RunSettings(mode, rate, duration, seed, resetAt, retain, strag, fixRate, tagCount);
  }
}
