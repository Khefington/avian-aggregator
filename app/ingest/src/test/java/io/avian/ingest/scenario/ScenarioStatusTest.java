package io.avian.ingest.scenario;

import static org.assertj.core.api.Assertions.assertThat;

import io.avian.common.sim.ChecklistRow;
import io.avian.common.sim.SightingRow;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Tests the scenario status: totals add up step by step and outlive the run. */
class ScenarioStatusTest {

  private static ScenarioBatch batch(int sightings, int checklists) {
    SightingRow s = new SightingRow("s", "Robin", "40", "-100", 0, 1, null);
    ChecklistRow c = new ChecklistRow("c", "o", "40", "-100", 0, 30, List.of());
    return new ScenarioBatch(Collections.nCopies(sightings, s), Collections.nCopies(sightings, "c"),
        Collections.nCopies(checklists, c), List.of(), List.of(), List.of());
  }

  @Test
  void totalsAddUpAndStayAfterTheRunStops() {
    ScenarioStatus running = ScenarioStatus.idle(null, null)
        .plus(true, 1_000, batch(2_000, 500), 0, 0, 2_000, 0, null, null)
        .plus(true, 2_000, batch(1_000, 250), 0, 0, 1_000, 0, null, null);
    assertThat(running.sentSightings()).isEqualTo(3_000);
    assertThat(running.sentChecklists()).isEqualTo(750);

    ScenarioStatus stopped = ScenarioStatus.idle(running, "duration reached");
    assertThat(stopped.running()).isFalse();
    assertThat(stopped.sentPerSecond()).isZero();
    assertThat(stopped.sentSightings()).isEqualTo(3_000);
    assertThat(stopped.elapsedMs()).isEqualTo(2_000);
  }

  @Test
  void theRunsAveragesAreAttachedWhenRead() {
    RunThroughput m = new RunThroughput(10, 10, 0, 5, 5, 2_000, true);
    ScenarioStatus s = ScenarioStatus.idle(null, null).withMessages(m);
    assertThat(s.messages()).isEqualTo(m);
    assertThat(s.withSentPerSecond(3).messages()).isEqualTo(m);
  }
}
