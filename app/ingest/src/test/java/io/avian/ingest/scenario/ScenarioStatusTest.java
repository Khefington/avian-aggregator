package io.avian.ingest.scenario;

import static org.assertj.core.api.Assertions.assertThat;

import io.avian.common.sim.ChecklistRow;
import io.avian.common.sim.FixRow;
import io.avian.common.sim.SightingRow;
import java.util.Collections;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Tests the scenario status's run average: every kind of record counts, and it outlives the run. */
class ScenarioStatusTest {

  private static ScenarioBatch batch(int sightings, int checklists, int fixes) {
    SightingRow s = new SightingRow("s", "Robin", "40", "-100", 0, 1, null);
    ChecklistRow c = new ChecklistRow("c", "o", "40", "-100", 0, 30, List.of());
    FixRow f = new FixRow("T1", "Mallard", "40", "-100", 0);
    return new ScenarioBatch(Collections.nCopies(sightings, s), Collections.nCopies(sightings, "c"),
        Collections.nCopies(checklists, c), Collections.nCopies(fixes, f), List.of(), List.of());
  }

  @Test
  void averageCountsEveryRecordOverTheWholeRunningTime() {
    ScenarioStatus s = ScenarioStatus.idle(null, null)
        .plus(true, 1_000, batch(2_000, 500, 20), 0, 0, 2_000, 0, null, null)
        .plus(true, 2_000, batch(1_000, 250, 20), 0, 0, 1_000, 0, null, null);
    assertThat(s.sentRecords()).isEqualTo(3_790);
    assertThat(s.averagePerSecond()).isEqualTo(1_895); // 3,790 records in 2 seconds
  }

  @Test
  void averageStaysAfterTheRunStopsAndStartsAgainWithTheNextRun() {
    ScenarioStatus running = ScenarioStatus.idle(null, null)
        .plus(true, 4_000, batch(4_000, 0, 0), 0, 0, 1_000, 0, null, null);
    ScenarioStatus stopped = ScenarioStatus.idle(running, "duration reached");
    assertThat(stopped.running()).isFalse();
    assertThat(stopped.sentPerSecond()).isZero();
    assertThat(stopped.averagePerSecond()).isEqualTo(1_000);
    assertThat(ScenarioStatus.idle(null, null).averagePerSecond()).isZero();
  }
}
