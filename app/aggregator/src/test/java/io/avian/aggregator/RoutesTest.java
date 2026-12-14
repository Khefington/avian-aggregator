package io.avian.aggregator;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

/** Tests planned routes: a track can begin with its route, and a new leg starts a new line. */
class RoutesTest extends TopologyTestBase {

  @Test
  void aRouteBeforeAnyFixGivesAPlannedTrackWithNoFixes() {
    route("T1", "Mallard", 1000, 61_000, 0);
    var t = materialize(tracksAgg).get("T1").track();
    assertThat(t.fixes()).isZero();
    assertThat(t.points()).isEmpty();
    assertThat(t.plan().startMs()).isEqualTo(1000);
    fix("T1", "Mallard", 31, 2000, 0);
    t = materialize(tracksAgg).get("T1").track();
    assertThat(t.fixes()).isEqualTo(1);
    assertThat(t.plan().endMs()).isEqualTo(61_000);
  }

  @Test
  void aNewLegKeepsOnlyFixesFromItsStartAndTheTotalCount() {
    route("T1", "Mallard", 1000, 30_000, 0);
    fix("T1", "Mallard", 31, 2000, 0);
    fix("T1", "Mallard", 35, 20_000, 0);
    route("T1", "Mallard", 30_000, 50_000, 0);
    fix("T1", "Mallard", 36, 31_000, 0);
    var t = materialize(tracksAgg).get("T1").track();
    assertThat(t.fixes()).isEqualTo(3);
    assertThat(t.points()).hasSize(1);
    assertThat(t.plan().startMs()).isEqualTo(30_000);
  }

  @Test
  void aLateFixFromThePreviousLegCountsButIsNotDrawn() {
    route("T1", "Mallard", 30_000, 50_000, 0); // the new leg's route arrives first
    fix("T1", "Mallard", 35, 29_000, 0);        // then a fix of the previous leg
    fix("T1", "Mallard", 36, 31_000, 0);
    var t = materialize(tracksAgg).get("T1").track();
    assertThat(t.fixes()).isEqualTo(2);
    assertThat(t.points()).hasSize(1);
    assertThat(t.points().get(0)[2]).isEqualTo(31_000.0);
  }

  @Test
  void theSameRoutePublishedAgainKeepsTheLine() {
    route("T1", "Mallard", 1000, 30_000, 0);
    fix("T1", "Mallard", 31, 2000, 0);
    fix("T1", "Mallard", 32, 3000, 0);
    // for example, sent again after a Clear that kept Mallard
    route("T1", "Mallard", 1000, 30_000, 0);
    assertThat(materialize(tracksAgg).get("T1").track().points()).hasSize(2);
  }

  @Test
  void aClearRemovesRoutesExceptKeptSpeciesAndDropsOldRoutes() {
    route("T1", "Mallard", 1000, 30_000, 0);
    route("T2", "Bald Eagle", 1000, 30_000, 0);
    reset(111, "Mallard");
    route("T3", "Bald Eagle", 1000, 30_000, 0); // sent before the Clear, arrives after it
    route("T4", "Bald Eagle", 40_000, 70_000, 111);
    var view = materialize(tracksAgg);
    assertThat(view).containsOnlyKeys("T1", "T4");
    assertThat(view.get("T1").track().plan().startMs()).isEqualTo(1000);
  }
}
