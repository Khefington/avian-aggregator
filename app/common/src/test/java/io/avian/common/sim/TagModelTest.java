package io.avian.common.sim;

import static org.assertj.core.api.Assertions.assertThat;

import io.avian.common.model.RoutePlan;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.junit.jupiter.api.Test;

/**
 * Tests the simulated tagged birds: legs span a whole flyway, follow on from each other, and last
 * as configured.
 */
class TagModelTest {
  private static final long T0 = 1_800_000_000_000L;

  @Test
  void aTagIsTheSameBirdInEveryRunWhateverTheSeed() {
    List<RoutePlan> a = new TagModel(1, 50, 60_000L).advance(T0);
    List<RoutePlan> b = new TagModel(999, 50, 60_000L).advance(T0);
    for (int i = 0; i < a.size(); i++) {
      assertThat(a.get(i).tagId()).isEqualTo(b.get(i).tagId());
      assertThat(a.get(i).species()).isEqualTo(b.get(i).species());
    }
  }

  @Test
  void aFixedLengthLegLastsTheWholeRunAndSpansTheContinent() {
    List<RoutePlan> plans = new TagModel(1, 24, 300_000L).advance(T0);
    assertThat(plans).hasSize(24);
    for (RoutePlan p : plans) {
      assertThat(p.startMs()).isEqualTo(T0);
      assertThat(p.endMs()).isEqualTo(T0 + 300_000);
      double latSpan = Math.abs(p.path().get(0)[1] - p.path().get(p.path().size() - 1)[1]);
      assertThat(latSpan).as(p.tagId()).isGreaterThan(20); // a whole flyway: about 2,500 km or more
    }
    assertThat(new TagModel(1, 24, 300_000L).advance(T0 + 400_000)).hasSize(24);
  }

  @Test
  void legsUntilStoppedLast20To59SecondsAndJoinUp() {
    TagModel m = new TagModel(2, 6);
    Map<String, List<RoutePlan>> legs = new TreeMap<>();
    for (long t = T0; t <= T0 + 300_000; t += 1_000) {
      m.advance(t).forEach(p -> legs.computeIfAbsent(p.tagId(), k -> new ArrayList<>()).add(p));
    }
    assertThat(legs).hasSize(6);
    for (List<RoutePlan> tag : legs.values()) {
      // 300 seconds of legs shorter than a minute each
      assertThat(tag.size()).isGreaterThanOrEqualTo(5);
      for (int i = 0; i < tag.size(); i++) {
        RoutePlan p = tag.get(i);
        assertThat(p.endMs() - p.startMs()).isBetween(20_000L, 59_999L);
        if (i > 0) {
          RoutePlan prev = tag.get(i - 1);
          assertThat(p.startMs()).isEqualTo(prev.endMs());
          double[] end = prev.path().get(prev.path().size() - 1);
          double[] start = p.path().get(0);
          assertThat(Math.hypot(end[0] - start[0], end[1] - start[1])).isLessThan(0.01);
        }
      }
    }
  }

  @Test
  void fixesFollowTheRouteAndRoutesSwingWideOfTheFlyway() {
    TagModel m = new TagModel(3, 1, 100_000L);
    RoutePlan p = m.advance(T0).get(0);
    for (long t = T0; t <= T0 + 100_000; t += 10_000) {
      FixRow f = m.nextFix(t);
      double[] want = p.positionAt(p.progressAt(t));
      assertThat(Math.abs(Double.parseDouble(f.lon()) - want[0])).isLessThan(0.05);
      assertThat(Math.abs(Double.parseDouble(f.lat()) - want[1])).isLessThan(0.05);
    }
    double swing = 0;
    for (double[] pt : p.path()) {
      double nearest = Double.MAX_VALUE;
      for (FlywayRoute fw : Flyways.ALL) {
        for (int j = 0; j <= 200; j++) {
          double[] c = RouteGeometry.center(fw.points(), j / 200.0);
          nearest = Math.min(nearest, Math.hypot(c[0] - pt[1], (c[1] - pt[0])
              * Math.cos(Math.toRadians(pt[1]))));
        }
      }
      swing = Math.max(swing, nearest);
    }
    assertThat(swing * 111).as("km from the nearest flyway center line").isGreaterThan(150);
  }
}
