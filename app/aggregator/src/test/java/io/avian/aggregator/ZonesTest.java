package io.avian.aggregator;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** Zones are data: they appear exactly once, and every Clear removes them, kept species or not. */
class ZonesTest extends TopologyTestBase {

  @Test
  void publishedZonesAppearOnceEach() {
    zone("Z1", 0);
    zone("Z2", 0);
    zone("Z1", 0); // the same zone again replaces it
    assertThat(materialize(zonesAgg)).containsOnlyKeys("Z1", "Z2");
  }

  @Test
  void aClearRemovesEveryZoneEvenWhenItKeepsSpecies() {
    zone("Z1", 0);
    zone("Z2", 0);
    reset(111, "Mallard");
    assertThat(materialize(zonesAgg)).isEmpty();
  }

  @Test
  void aZoneStampedBeforeAClearNeverAppearsAfterIt() {
    zone("Z1", 0);
    reset(111);
    zone("Z2", 0); // late: stamped before the Clear
    zone("Z3", 111);
    assertThat(materialize(zonesAgg)).containsOnlyKeys("Z3");
  }
}
