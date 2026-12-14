package io.avian.aggregator;

import static org.assertj.core.api.Assertions.assertThat;

import io.avian.common.model.AggEvent;
import io.avian.common.model.Track;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** Tests GPS tracks: fixes in time order, thinning of old points, and the Clear rules. */
class TracksTest extends TopologyTestBase {

  @Test
  void tracksKeepFixesInTimeOrderAndCountEveryFix() {
    fix("T1", "Mallard", 45, 1000, 0);
    fix("T1", "Mallard", 44, 3000, 0);
    fix("T1", "Mallard", 44.5, 2000, 0); // arrives late: put in its place by time
    var t = materialize(tracksAgg).get("T1").track();
    assertThat(t.fixes()).isEqualTo(3);
    assertThat(t.points()).extracting(p -> p[2]).containsExactly(1000.0, 2000.0, 3000.0);
  }

  @Test
  void longTracksThinOldPointsButKeepWhereTheyStarted() {
    int n = Track.MAX_POINTS * 3;
    for (int i = 0; i < n; i++) {
      fix("T1", "Mallard", 40, i, 0);
    }
    var t = materialize(tracksAgg).get("T1").track();
    assertThat(t.fixes()).isEqualTo(n);
    assertThat(t.points()).hasSizeLessThanOrEqualTo(Track.MAX_POINTS);
    assertThat(t.points().get(0)[2]).isEqualTo(0.0); // the first point is always kept
    // The newest points are kept at full detail.
    var newest = t.points().subList(t.points().size() - Track.NEWEST_KEPT / 2, t.points().size());
    for (int i = 0; i < newest.size(); i++) {
      assertThat(newest.get(i)[2]).isEqualTo(n - newest.size() + i);
    }
  }

  @Test
  void clearDropsTracksExceptKeptSpeciesAndStragglersFollowTheSameRule() {
    fix("T1", "Mallard", 45, 1000, 0);
    fix("T2", "Bald Eagle", 45, 1000, 0);
    reset(111, "Mallard");
    fix("T1", "Mallard", 44, 2000, 0);    // sent before the Clear, species retained: counted
    fix("T2", "Bald Eagle", 44, 2000, 0); // sent before the Clear, species not retained: thrown away
    fix("T3", "Bald Eagle", 44, 2000, 111);

    Map<String, AggEvent> view = materialize(tracksAgg);
    assertThat(view).containsOnlyKeys("T1", "T3");
    assertThat(view.get("T1").track().fixes()).isEqualTo(2);
    assertThat(view.get("T3").track().fixes()).isEqualTo(1);
  }
}
