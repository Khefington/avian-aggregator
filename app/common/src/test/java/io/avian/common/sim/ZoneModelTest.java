package io.avian.common.sim;

import static org.assertj.core.api.Assertions.assertThat;

import io.avian.common.model.Zone;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Tests the zone schedule: flyways first, then a new zone every few seconds, a restart after a
 * Clear, and unique names.
 */
class ZoneModelTest {
  private static final long T0 = 1_800_000_000_000L;

  @Test
  void aRunStartsWithTheFourFlywaysAsClosedCorridors() {
    List<Zone> first = new ZoneModel(1).due(T0);
    assertThat(first).hasSize(4).allMatch(z -> z.kind().equals(Zone.FLYWAY));
    for (Zone z : first) {
      assertThat(z.ring()).hasSizeGreaterThan(10);
      assertThat(z.ring().get(0)).containsExactly(z.ring().get(z.ring().size() - 1));
    }
  }

  @Test
  void sanctuariesAndControlZonesAppearEveryFiveSecondsUpToTwelve() {
    ZoneModel m = new ZoneModel(1);
    m.due(T0);
    assertThat(m.due(T0 + 4_999)).isEmpty();
    assertThat(m.due(T0 + 5_000)).singleElement()
        .satisfies(z -> assertThat(z.kind()).isEqualTo(Zone.SANCTUARY));
    assertThat(m.due(T0 + 10_000)).singleElement().satisfies(z -> {
      assertThat(z.kind()).isEqualTo(Zone.HPAI);
      assertThat(z.radiusKm()).isBetween(30.0, 110.0);
    });
    assertThat(m.due(T0 + 3_600_000)).hasSize(ZoneModel.MAX_ZONES - 2);
    assertThat(m.due(T0 + 7_200_000)).isEmpty();
  }

  @Test
  void aRestartBringsTheFlywaysBackAndNewZonesGetNewIds() {
    ZoneModel m = new ZoneModel(7);
    Set<String> ids = new HashSet<>();
    m.due(T0).forEach(z -> ids.add(z.zoneId()));
    m.due(T0 + 60_000).forEach(z -> assertThat(ids.add(z.zoneId())).isTrue());
    List<Zone> again = m.restart(T0 + 61_000);
    assertThat(again).hasSize(4).allMatch(z -> z.kind().equals(Zone.FLYWAY));
    m.due(T0 + 70_000).forEach(z -> assertThat(ids.add(z.zoneId())).isTrue());
  }

  @Test
  void twoRunsWithoutAClearInBetweenNeverShareAZoneName() {
    Set<String> names = new HashSet<>();
    for (long seed : new long[] {7, 11}) {
      ZoneModel m = new ZoneModel(seed);
      m.due(T0); // the first call starts the schedule
      m.due(T0 + 60_000).stream()
          .filter(z -> !z.kind().equals(Zone.FLYWAY)) // a flyway is the same corridor in every run
          .forEach(z -> assertThat(names.add(z.name())).as(z.name()).isTrue());
    }
    assertThat(names).hasSize(24);
  }
}
