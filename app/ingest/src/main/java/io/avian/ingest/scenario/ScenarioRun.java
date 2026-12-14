package io.avian.ingest.scenario;

import io.avian.common.metrics.TokenBucket;

/**
 * One run's id, clock and speed limits. Timing uses a clock that only moves forward, so a change of
 * the computer's clock can't stall the run or make it send a flood (see TokenBucket).
 */
final class ScenarioRun {
  private final String runId;
  private final RunSettings settings;
  private final long startedAtMs;
  private final ScenarioGenerator generator;
  private final TokenBucket bucket;
  private final TokenBucket fixBucket;
  private final long startedNanos;

  ScenarioRun(RunSettings settings) {
    this.settings = settings;
    // A route lasts the whole run, or random legs under a minute when the run has no end.
    Long legMs = settings.durationSeconds() == null ? null : settings.durationSeconds() * 1000L;
    this.generator = new ScenarioGenerator(settings.seed(), settings.tags(), legMs);
    this.fixBucket = settings.fixesPerSecond() == 0 ? null
        : new TokenBucket(settings.fixesPerSecond(), settings.fixesPerSecond());
    // Allow up to one second's worth at once: smooths out timing hiccups, and FILES mode steps once
    // a second.
    this.bucket = new TokenBucket(settings.rate(), settings.rate());
    this.startedNanos = System.nanoTime();
    this.startedAtMs = System.currentTimeMillis(); // only for display
    this.runId = Long.toString(startedAtMs, 36);
  }

  String runId() {
    return runId;
  }

  RunSettings settings() {
    return settings;
  }

  long startedAtMs() {
    return startedAtMs;
  }

  ScenarioGenerator generator() {
    return generator;
  }

  long elapsedMs() {
    return (System.nanoTime() - startedNanos) / 1_000_000L;
  }

  /** As many sightings and fixes as the rate allows since the last call. */
  ScenarioBatch nextBatch(long now) {
    return generator.generate(bucket.take(), fixBucket == null ? 0 : fixBucket.take(), now);
  }
}
