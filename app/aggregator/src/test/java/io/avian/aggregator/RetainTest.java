package io.avian.aggregator;

import static org.assertj.core.api.Assertions.assertThat;

import io.avian.common.model.AggEvent;
import io.avian.common.model.AggKey;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Clear with kept species: what survives, what is dropped, and the since-Clear totals. */
class RetainTest extends TopologyTestBase {

  @Test
  void retainKeepsChosenSpeciesAndClearsTheRest() {
    send(sighting("84a", "Robin", 2), 0);
    send(sighting("84b", "Robin", 1), 0);
    send(sighting("84a", "Jay", 4), 0);
    reset(111, "Robin");

    Map<String, AggEvent> view = materialize(agg);
    assertThat(view).containsOnlyKeys(AggKey.of("84a", "Robin"), AggKey.of("84b", "Robin"));
    var robin = view.get(AggKey.of("84a", "Robin")).count();
    assertThat(robin.sightings()).isEqualTo(1);
    assertThat(robin.birds()).isEqualTo(2);
    assertThat(robin.birdsSinceClear()).isZero(); // effort restarts, so per-hour restarts too
  }

  @Test
  void retainedSpeciesKeepsCountingAndTracksBirdsSinceTheClear() {
    send(sighting("84a", "Robin", 2), 0);
    reset(111, "Robin");
    send(sighting("84a", "Robin", 3), 111);

    var robin = materialize(agg).get(AggKey.of("84a", "Robin")).count();
    assertThat(robin.sightings()).isEqualTo(2);
    assertThat(robin.birds()).isEqualTo(5);
    assertThat(robin.sightingsSinceClear()).isEqualTo(1);
    assertThat(robin.birdsSinceClear()).isEqualTo(3);
    assertThat(robin.birdsForEffort()).isEqualTo(3);
  }

  @Test
  void inFlightDataOfARetainedSpeciesIsCountedOtherSpeciesIsDropped() {
    send(sighting("84a", "Robin", 1), 0);
    reset(111, "Robin");
    // Stamped before the Clear, arriving after it (a chunk committed just after the marker).
    send(sighting("84a", "Robin", 5), 0);
    send(sighting("84c", "Robin", 1), 0);
    send(sighting("84a", "Jay", 7), 0);

    Map<String, AggEvent> view = materialize(agg);
    assertThat(view).containsOnlyKeys(AggKey.of("84a", "Robin"), AggKey.of("84c", "Robin"));
    assertThat(view.get(AggKey.of("84a", "Robin")).count().birds()).isEqualTo(6);
    assertThat(view.get(AggKey.of("84c", "Robin")).count().birds()).isEqualTo(1);
  }

  @Test
  void effortIsAlwaysClearedEvenWhenSpeciesAreRetained() {
    checklist("c1", "84a", 60, 0);
    reset(111, "Robin");
    checklist("c2", "84a", 45, 0);   // in flight from before: dropped, effort is never retained
    checklist("c3", "84b", 20, 111);

    Map<String, AggEvent> view = materialize(effortAgg);
    assertThat(view).containsOnlyKeys("84b");
  }

  @Test
  void survivalNeedsEveryResetInBetweenToRetainTheSpecies() {
    send(sighting("84a", "Robin", 1), 0);
    reset(111, "Robin");
    reset(222); // full Clear
    send(sighting("84a", "Robin", 9), 0);    // two resets ago, a full Clear since: dropped
    send(sighting("84a", "Robin", 9), 111);  // one reset ago, a full Clear: dropped
    send(sighting("84d", "Robin", 1), 222);

    Map<String, AggEvent> view = materialize(agg);
    assertThat(view).containsOnlyKeys(AggKey.of("84d", "Robin"));
  }

  @Test
  void chainedRetainsCarryTheFullTotals() {
    send(sighting("84a", "Robin", 1), 0);
    reset(111, "Robin", "Jay");
    send(sighting("84a", "Robin", 2), 111);
    send(sighting("84a", "Jay", 3), 111);
    reset(222, "Robin");
    send(sighting("84a", "Robin", 4), 0); // stamped two Clears ago, Robin kept by both: counted

    Map<String, AggEvent> view = materialize(agg);
    assertThat(view).containsOnlyKeys(AggKey.of("84a", "Robin"));
    var robin = view.get(AggKey.of("84a", "Robin")).count();
    assertThat(robin.sightings()).isEqualTo(3);
    assertThat(robin.birds()).isEqualTo(7);
    assertThat(robin.birdsSinceClear()).isEqualTo(4);
  }

  @Test
  void aRepeatedMarkerIsIgnored() {
    send(sighting("84a", "Robin", 1), 0);
    reset(111, "Robin");
    send(sighting("84a", "Robin", 1), 111);
    reset(111, "Robin"); // the same marker again (e.g. re-delivered): must not reset since-clear
    assertThat(materialize(agg).get(AggKey.of("84a", "Robin")).count().birdsSinceClear())
        .isEqualTo(1);
  }
}
