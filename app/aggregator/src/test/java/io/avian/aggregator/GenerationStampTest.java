package io.avian.aggregator;

import static org.assertj.core.api.Assertions.assertThat;

import io.avian.common.model.AggEvent;
import io.avian.common.model.AggKey;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Tests that every total carries the generation it was counted in, which the views rely on. */
class GenerationStampTest extends TopologyTestBase {

  @Test
  void totalsCarryTheirGenerationAndCarriedTotalsTheNewOne() {
    send(sighting("84a", "Robin", 2), 0);
    send(sighting("84b", "Jay", 1), 0);
    assertThat(materialize(agg).get(AggKey.of("84a", "Robin")).generation()).isZero();

    reset(111, "Robin");
    send(sighting("84c", "Jay", 1), 111);
    Map<String, AggEvent> after = materialize(agg);
    assertThat(after.get(AggKey.of("84a", "Robin")).generation()).isEqualTo(111); // carried
    assertThat(after.get(AggKey.of("84c", "Jay")).generation()).isEqualTo(111);
  }

  @Test
  void effortTracksAndZonesAreStampedToo() {
    reset(111);
    checklist("c1", "84a", 30, 111);
    fix("T1", "Mallard", 44, 1000, 111);
    zone("z1", 111);
    assertThat(materialize(effortAgg).get("84a").generation()).isEqualTo(111);
    assertThat(materialize(tracksAgg).get("T1").generation()).isEqualTo(111);
    assertThat(materialize(zonesAgg).get("z1").generation()).isEqualTo(111);
  }
}
