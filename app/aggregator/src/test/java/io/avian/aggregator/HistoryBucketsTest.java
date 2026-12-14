package io.avian.aggregator;

import static org.assertj.core.api.Assertions.assertThat;

import io.avian.common.model.HistoryEvent;
import io.avian.common.model.HistoryEventType;
import io.avian.common.model.RawEvent;
import io.avian.common.model.ResetMarker;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/**
 * Tests the history: 10-second buckets per generation, Clear markers, and totals carried into a new
 * generation.
 */
class HistoryBucketsTest extends TopologyTestBase {

  @Test
  void historyHoldsTenSecondBucketsPerGenerationAndResetMarkers() {
    sendAt(sighting("84a", "Robin", 2), 0, T0.plusSeconds(1));
    sendAt(sighting("84a", "Robin", 1), 0, T0.plusSeconds(4));
    sendAt(sighting("84a", "Robin", 1), 0, T0.plusSeconds(12)); // the next 10-second bucket
    // wait long enough for the waiting buckets to be sent
    driver.advanceWallClockTime(Duration.ofSeconds(2));
    raw.pipeInput("__reset__", RawEvent.of(new ResetMarker(111, "t", 12)), T0.plusSeconds(15));
    sendAt(sighting("84a", "Robin", 5), 111, T0.plusSeconds(16));
    driver.advanceWallClockTime(Duration.ofSeconds(2));

    // Add up the buckets per key, the way the view's history database does.
    Map<String, long[]> buckets = new HashMap<>();
    List<HistoryEvent> resets = new ArrayList<>();
    for (HistoryEvent e : history.readValuesToList()) {
      if (e.type() == HistoryEventType.RESET) {
        resets.add(e);
        continue;
      }
      long[] v = buckets.computeIfAbsent(e.key(), k -> new long[2]);
      v[0] += e.sightings();
      v[1] += e.birds();
    }
    long b0 = T0.toEpochMilli();
    assertThat(buckets.get("0|" + b0 + "|84a|Robin")).containsExactly(2, 3);
    assertThat(buckets.get("0|" + (b0 + 10_000) + "|84a|Robin")).containsExactly(1, 1);
    assertThat(buckets.get("111|" + (b0 + 10_000) + "|84a|Robin")).containsExactly(1, 5);
    assertThat(resets).extracting(HistoryEvent::gen).containsExactly(111L);
    assertThat(resets.get(0).atMs()).isEqualTo(T0.plusSeconds(15).toEpochMilli());
  }

  @Test
  void historyGetsACarryRecordForEachRetainedKeyAfterTheResetMarker() {
    sendAt(sighting("84a", "Robin", 2), 0, T0.plusSeconds(1));
    sendAt(sighting("84a", "Jay", 1), 0, T0.plusSeconds(2));
    driver.advanceWallClockTime(Duration.ofSeconds(2));
    history.readValuesToList();
    raw.pipeInput("__reset__",
        RawEvent.of(new ResetMarker(111, "t", 12, List.of("Robin"))), T0.plusSeconds(15));

    List<HistoryEvent> out = history.readValuesToList();
    assertThat(out).extracting(HistoryEvent::type)
        .containsExactly(HistoryEventType.RESET, HistoryEventType.CARRY);
    HistoryEvent carry = out.get(1);
    assertThat(carry.gen()).isEqualTo(111);
    assertThat(carry.species()).isEqualTo("Robin");
    assertThat(carry.sightings()).isEqualTo(1);
    assertThat(carry.birds()).isEqualTo(2);
  }
}
