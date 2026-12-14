package io.avian.aggregator;

import static org.assertj.core.api.Assertions.assertThat;

import io.avian.common.model.AggEvent;
import io.avian.common.model.AggKey;
import io.avian.common.model.Checklist;
import io.avian.common.model.RawEvent;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.streams.KeyValue;
import org.junit.jupiter.api.Test;

/** Tests basic counting and a plain Clear: nothing sent before a Clear is counted after it. */
class CountingAndResetTest extends TopologyTestBase {

  @Test
  void countsSightingsAndBirdsPerCellAndSpecies() {
    send(sighting("84a", "Robin", 1), 0);
    send(sighting("84a", "Robin", 3), 0);
    send(sighting("84b", "Robin", 1), 0);
    send(sighting("84a", "Cardinal", 2), 0);

    Map<String, AggEvent> view = materialize(agg);

    assertThat(view).hasSize(3);
    assertThat(view.get(AggKey.of("84a", "Robin")).count().sightings()).isEqualTo(2);
    assertThat(view.get(AggKey.of("84a", "Robin")).count().birds()).isEqualTo(4);
    assertThat(view.get(AggKey.of("84a", "Cardinal")).count().birds()).isEqualTo(2);
  }

  @Test
  void resetClearsEverythingAndEmitsTombstonesAndANotice() {
    send(sighting("84a", "Robin", 1), 0);
    send(sighting("84b", "Jay", 1), 0);
    reset(111);

    List<KeyValue<String, AggEvent>> out = agg.readKeyValuesToList();
    AggEvent notice = out.get(out.size() - 1).value;
    assertThat(notice.resetId()).isEqualTo(111);
    assertThat(notice.clearedKeys()).isEqualTo(2);
    Map<String, AggEvent> view = new LinkedHashMap<>();
    out.forEach(kv -> {
      if (kv.value == null) {
        view.remove(kv.key);
      } else {
        view.put(kv.key, kv.value);
      }
    });
    view.keySet().removeIf(AggKey::isReset);
    assertThat(view).isEmpty();
  }

  @Test
  void dataFromBeforeAResetIsNeverCountedAfterIt() {
    send(sighting("84a", "Robin", 1), 0);
    reset(111);
    // Late arrivals from before the Clear (for example, sent just before it): thrown away.
    send(sighting("84a", "Robin", 5), 0);
    send(sighting("84c", "Hawk", 1), 0);
    // New records sent after the Clear: counted from zero.
    send(sighting("84a", "Robin", 2), 111);

    Map<String, AggEvent> counts = materialize(agg);

    assertThat(counts).containsOnlyKeys(AggKey.of("84a", "Robin"));
    assertThat(counts.get(AggKey.of("84a", "Robin")).count().sightings()).isEqualTo(1);
    assertThat(counts.get(AggKey.of("84a", "Robin")).count().birds()).isEqualTo(2);
  }

  @Test
  void secondResetAlsoInvalidatesTheFirstResetsGeneration() {
    reset(111);
    send(sighting("84a", "Robin", 1), 111);
    reset(222);
    // sent after Clear 111 but arrives after Clear 222: thrown away
    send(sighting("84a", "Robin", 1), 111);
    send(sighting("84a", "Robin", 1), 222);

    assertThat(materialize(agg).get(AggKey.of("84a", "Robin")).count().sightings()).isEqualTo(1);
  }

  @Test
  void effortIsSummedPerCellWithTheSameResetRules() {
    effortRaw.pipeInput("84a", RawEvent.of(new Checklist("c1", "o", 40, -100, 0, 60, "84a"), 0));
    effortRaw.pipeInput("84a", RawEvent.of(new Checklist("c2", "o", 40, -100, 0, 30, "84a"), 0));
    reset(111);
    effortRaw.pipeInput("84a", RawEvent.of(new Checklist("c3", "o", 40, -100, 0, 45, "84a"), 0));
    effortRaw.pipeInput("84b", RawEvent.of(new Checklist("c4", "o", 40, -100, 0, 20, "84b"), 111));

    Map<String, AggEvent> view = materialize(effortAgg);

    assertThat(view).containsOnlyKeys("84b");
    assertThat(view.get("84b").effort().checklists()).isEqualTo(1);
    assertThat(view.get("84b").effort().minutes()).isEqualTo(20);
  }
}
