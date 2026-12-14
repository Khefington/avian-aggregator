package io.avian.ingest.scenario;

import com.fasterxml.jackson.annotation.JsonInclude;

/** The scenario player's state, as GET /api/scenario shows it. Each status is a fixed snapshot. */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record ScenarioStatus(boolean running, String runId, String mode, int targetRate,
    Integer durationSeconds, Long startedAtMs, long elapsedMs, long sentSightings,
    long sentBirds, long sentChecklists, long sentMinutes, long sentPerSecond,
    long filesWritten, Long generation, String lastError, String stoppedReason,
    AutoResetStatus autoReset) {

  /**
   * Not running: the last run's totals with the reason it stopped (or an empty status if there was
   * none).
   */
  static ScenarioStatus idle(ScenarioStatus last, String reason) {
    if (last == null) {
      return new ScenarioStatus(false, null, null, 0, null, null, 0, 0, 0, 0, 0, 0, 0, null, null,
          null, null);
    }
    return new ScenarioStatus(false, last.runId(), last.mode(), last.targetRate(),
        last.durationSeconds(), last.startedAtMs(), last.elapsedMs(), last.sentSightings(),
        last.sentBirds(), last.sentChecklists(), last.sentMinutes(), 0, last.filesWritten(),
        last.generation(), last.lastError(), reason, last.autoReset());
  }

  /** A run that has just started. */
  static ScenarioStatus started(String runId, RunSettings run, long startedAtMs, Long generation,
      AutoResetStatus autoReset) {
    return new ScenarioStatus(true, runId, run.mode().name(), run.rate(), run.durationSeconds(),
        startedAtMs, 0, 0, 0, 0, 0, 0, 0, generation, null, null, autoReset);
  }

  ScenarioStatus withSentPerSecond(long perSecond) {
    return new ScenarioStatus(running, runId, mode, targetRate, durationSeconds, startedAtMs,
        elapsedMs, sentSightings, sentBirds, sentChecklists, sentMinutes, perSecond, filesWritten,
        generation, lastError, stoppedReason, autoReset);
  }

  ScenarioStatus withError(String error) {
    return new ScenarioStatus(running, runId, mode, targetRate, durationSeconds, startedAtMs,
        elapsedMs, sentSightings, sentBirds, sentChecklists, sentMinutes, sentPerSecond,
        filesWritten, generation, error, null, autoReset);
  }

  ScenarioStatus withAutoReset(AutoResetStatus a) {
    return new ScenarioStatus(running, runId, mode, targetRate, durationSeconds, startedAtMs,
        elapsedMs, sentSightings, sentBirds, sentChecklists, sentMinutes, sentPerSecond,
        filesWritten, generation, lastError, stoppedReason, a);
  }

  /** This status plus one step's sends. Clears the last error and stop reason. */
  ScenarioStatus plus(boolean stillRunning, long elapsed, ScenarioBatch b, long birds,
      long minutes, long perSecond, long files, Long gen, AutoResetStatus a) {
    return new ScenarioStatus(stillRunning, runId, mode, targetRate, durationSeconds, startedAtMs,
        elapsed, sentSightings + b.sightings().size(), sentBirds + birds,
        sentChecklists + b.checklists().size(), sentMinutes + minutes, perSecond,
        filesWritten + files, gen, null, null, a);
  }
}
