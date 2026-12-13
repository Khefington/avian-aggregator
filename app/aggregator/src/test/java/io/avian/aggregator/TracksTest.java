package io.avian.aggregator;

import static org.assertj.core.api.Assertions.assertThat;

import io.avian.common.model.AggEvent;
import io.avian.common.model.Track;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** GPS tracks: fix order, the newest-points window, and the Clear rules. */
class TracksTest extends TopologyTestBase {

  @Test
  void tracksKeepFixesInTimeOrderAndCountEveryFix() {
    fix("T1", "Mallard", 45, 1000, 0);
    fix("T1", "Mallard", 44, 3000, 0);
    fix("T1", "Mallard", 44.5, 2000, 0); // arrives late: inserted in time order
    var t = materialize(tracksAgg).get("T1").track();
    assertThat(t.fixes()).isEqualTo(3);
    assertThat(t.points()).extracting(p -> p[2]).containsExactly(1000.0, 2000.0, 3000.0);
  }

  @Test
  void tracksKeepOnlyTheNewestPoints() {
    for (int i = 0; i < Track.MAX_POINTS + 30; i++) {
      fix("T1", "Mallard", 40, i, 0);
    }
    var t = materialize(tracksAgg).get("T1").track();
    assertThat(t.fixes()).isEqualTo(Track.MAX_POINTS + 30);
    assertThat(t.points()).hasSize(Track.MAX_POINTS);
    assertThat(t.points().get(0)[2]).isEqualTo(30.0);
  }

  @Test
  void clearDropsTracksExceptKeptSpeciesAndStragglersFollowTheSameRule() {
    fix("T1", "Mallard", 45, 1000, 0);
    fix("T2", "Bald Eagle", 45, 1000, 0);
    reset(111, "Mallard");
    fix("T1", "Mallard", 44, 2000, 0);    // in flight, kept species: counted
    fix("T2", "Bald Eagle", 44, 2000, 0); // in flight, not kept: dropped
    fix("T3", "Bald Eagle", 44, 2000, 111);

    Map<String, AggEvent> view = materialize(tracksAgg);
    assertThat(view).containsOnlyKeys("T1", "T3");
    assertThat(view.get("T1").track().fixes()).isEqualTo(2);
    assertThat(view.get("T3").track().fixes()).isEqualTo(1);
  }
}
