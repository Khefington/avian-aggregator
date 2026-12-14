package io.avian.aggregator;

import static org.assertj.core.api.Assertions.assertThat;

import io.avian.common.model.AggEvent;
import io.avian.common.model.AggKey;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Tests skipping records that a committed clear is about to erase: the map ends up exactly as if
 * they had been counted and then cleared, and nothing a clear retains or hasn't erased is skipped.
 */
class ClearsAheadTest extends TopologyTestBase {
  // Requested an hour after the test records were produced, so it is ahead of all of them.
  static final long CLEAR = T0.toEpochMilli() + 3_600_000;

  @Test
  void recordsAheadOfACommittedClearAreSkippedAndTheMapEndsUpTheSame() {
    send(sighting("84a", "Robin", 2), 0);
    commit(CLEAR);
    long skippedBefore = ClearsAhead.SKIPPED.get();
    send(sighting("84a", "Robin", 3), 0); // still ahead of the marker: skipped
    send(sighting("84b", "Jay", 1), 0);
    checklist("c1", "84a", 30, 0);

    Map<String, AggEvent> beforeMarker = materialize(agg);
    assertThat(beforeMarker.get(AggKey.of("84a", "Robin")).count().birds()).isEqualTo(2);
    assertThat(beforeMarker).doesNotContainKey(AggKey.of("84b", "Jay"));
    assertThat(materialize(effortAgg)).isEmpty();
    assertThat(ClearsAhead.SKIPPED.get() - skippedBefore).isEqualTo(3);

    reset(CLEAR);
    send(sighting("84a", "Robin", 4), CLEAR); // after the clear: counted from zero
    Map<String, AggEvent> view = materialize(agg);
    assertThat(view).containsOnlyKeys(AggKey.of("84a", "Robin"));
    assertThat(view.get(AggKey.of("84a", "Robin")).count().birds()).isEqualTo(4);
  }

  @Test
  void retainedSpeciesAreStillCountedAndCarriedIntoTheNewGeneration() {
    send(sighting("84a", "Robin", 2), 0);
    commit(CLEAR, "Robin");
    send(sighting("84a", "Robin", 5), 0); // retained: counted, then carried
    send(sighting("84a", "Jay", 7), 0); // not retained: skipped
    reset(CLEAR, "Robin");

    Map<String, AggEvent> view = materialize(agg);
    assertThat(view).containsOnlyKeys(AggKey.of("84a", "Robin"));
    assertThat(view.get(AggKey.of("84a", "Robin")).count().birds()).isEqualTo(7);
  }

  @Test
  void aClearRequestedBeforeTheRecordWasProducedNeverSkipsIt() {
    // Its marker is behind these records (or expired), so it can't erase them.
    commit(T0.toEpochMilli() - 60_000);
    send(sighting("84a", "Robin", 2), 0);
    assertThat(materialize(agg).get(AggKey.of("84a", "Robin")).count().birds()).isEqualTo(2);
  }

  @Test
  void aClearAlreadyAppliedInThePartitionNeverSkips() {
    commit(CLEAR);
    reset(CLEAR);
    send(sighting("84a", "Robin", 2), CLEAR);
    assertThat(materialize(agg).get(AggKey.of("84a", "Robin")).count().birds()).isEqualTo(2);
  }

  @Test
  void zonesAndTracksAheadOfAClearAreSkippedToo() {
    commit(CLEAR, "Mallard");
    zone("z1", 0); // zones have no species, so no clear retains them
    fix("T1", "Mallard", 44, 1000, 0); // retained species: counted
    fix("T2", "Bald Eagle", 44, 1000, 0); // not retained: skipped
    assertThat(materialize(zonesAgg)).isEmpty();
    assertThat(materialize(tracksAgg)).containsOnlyKeys("T1");
  }
}
