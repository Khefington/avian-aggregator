package io.avian.view.live;

import static org.assertj.core.api.Assertions.assertThat;

import io.avian.common.Topics;
import io.avian.common.model.AggEvent;
import io.avian.common.model.CellCount;
import io.avian.common.model.EffortCount;
import io.avian.common.model.ResetMarker;
import io.avian.common.model.Track;
import io.avian.common.model.Zone;
import io.avian.view.ViewConfiguration;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Tests that a view clears its map the moment a Clear is known, without waiting for the
 * aggregator's tombstones, and ignores out-of-date totals that arrive afterwards.
 */
class AggregateViewClearTest {
  private final AggregateView view = new AggregateView(new ViewConfiguration());

  private void count(String cell, String species, long gen) {
    CellCount c = new CellCount(cell, species, 1, 1, 0, null, null);
    view.apply(Topics.AGG, cell + "|" + species, AggEvent.count(c).inGeneration(gen));
  }

  @Test
  void aClearEmptiesEveryLayerAtOnceExceptRetainedSpecies() {
    count("84a", "Robin", 0);
    count("84a", "Jay", 0);
    view.apply(Topics.EFFORT_AGG, "84a",
        AggEvent.effort(new EffortCount("84a", 1, 30)).inGeneration(0));
    view.apply(Topics.TRACKS_AGG, "T1",
        AggEvent.track(new Track("T1", "Jay", 1, List.of(), null)).inGeneration(0));
    view.apply(Topics.ZONES_AGG, "z1", AggEvent.zone(
        Zone.circle("z1", "reserve", "Marsh", 1, 2, 3, 0)).inGeneration(0));
    view.drainResetFlag();

    view.published(new ResetMarker(100, "test", 12, List.of("Robin")));

    assertThat(view.cells()).extracting(CellCount::species).containsExactly("Robin");
    assertThat(view.effort()).isEmpty();
    assertThat(view.layers().tracks()).isEmpty();
    assertThat(view.layers().zones()).isEmpty();
    assertThat(view.drainResetFlag()).as("browsers get a fresh snapshot").isTrue();
    assertThat(view.drainDirtyCells()).contains("84a|Jay");
  }

  @Test
  void lateTotalsFromBeforeTheClearStayHiddenAndNewOnesShow() {
    view.published(new ResetMarker(100, "test", 12, List.of()));
    count("84a", "Jay", 0); // a lagging partition, before its clear marker
    assertThat(view.cells()).isEmpty();

    count("84b", "Jay", 100);
    assertThat(view.cells()).extracting(CellCount::cell).containsExactly("84b");
    view.apply(Topics.AGG, "84b|Jay", null);
    assertThat(view.cells()).isEmpty();
  }
}
