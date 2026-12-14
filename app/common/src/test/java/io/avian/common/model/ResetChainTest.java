package io.avian.common.model;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.Set;
import org.junit.jupiter.api.Test;

/**
 * Tests the rule for whether a record from an earlier generation still counts after one or more
 * Clears.
 */
class ResetChainTest {
  private static ResetMarker full(long id) {
    return new ResetMarker(id, "t", 12);
  }

  private static ResetMarker keep(long id, String... species) {
    return new ResetMarker(id, "t", 12, List.of(species));
  }

  @Test
  void currentGenerationAlwaysCounts() {
    ResetChain c = ResetChain.empty();
    assertThat(c.accepts(0, "robin")).isTrue();
    assertThat(c.accepts(0, null)).isTrue();
    c = c.append(full(100));
    assertThat(c.accepts(100, "robin")).isTrue();
    assertThat(c.accepts(100, null)).isTrue();
  }

  @Test
  void fullClearDropsEverythingOlder() {
    ResetChain c = ResetChain.empty().append(full(100));
    assertThat(c.accepts(0, "robin")).isFalse();
    assertThat(c.accepts(0, null)).isFalse();
  }

  @Test
  void retainedSpeciesSurvivesOtherSpeciesAndEffortDoNot() {
    ResetChain c = ResetChain.empty().append(keep(100, "robin"));
    assertThat(c.accepts(0, "robin")).isTrue();
    assertThat(c.accepts(0, "jay")).isFalse();
    assertThat(c.accepts(0, null)).isFalse(); // effort is never retained by a Clear
  }

  @Test
  void survivalNeedsEveryLaterResetToRetain() {
    ResetChain c = ResetChain.empty().append(keep(100, "robin", "jay")).append(keep(200, "robin"))
        .append(keep(300, "robin", "jay"));
    assertThat(c.survivingSince(0)).isEqualTo(Set.of("robin"));
    assertThat(c.survivingSince(100)).isEqualTo(Set.of("robin"));
    assertThat(c.survivingSince(200)).isEqualTo(Set.of("robin", "jay"));
    assertThat(c.survivingSince(300)).isNull();
    c = c.append(full(400));
    assertThat(c.accepts(300, "robin")).isFalse(); // a Clear in between didn't retain Robins: thrown away
    assertThat(c.accepts(0, "robin")).isFalse();
  }

  @Test
  void orderIsLogOrderNotIdOrder() {
    // Two views sent Clears whose ids are out of order: 500 arrived before 400.
    ResetChain c = ResetChain.empty().append(keep(500, "robin")).append(full(400));
    assertThat(c.current()).isEqualTo(400);
    assertThat(c.accepts(500, "robin")).isFalse();
    assertThat(c.accepts(400, "jay")).isTrue();
  }

  @Test
  void unknownOrFutureGenerationIsDropped() {
    ResetChain c = ResetChain.empty().append(keep(100, "robin"));
    assertThat(c.accepts(42, "robin")).isFalse();
    assertThat(c.accepts(999, "robin")).isFalse();
  }

  @Test
  void appendIsIdempotentAndTruncationIsSafe() {
    ResetChain c = ResetChain.empty().append(keep(1, "robin"));
    assertThat(c.append(keep(1, "robin")).markers()).hasSize(1);
    for (int i = 2; i <= ResetChain.MAX + 5; i++) {
      c = c.append(keep(i, "robin"));
    }
    assertThat(c.markers()).hasSize(ResetChain.MAX);
    assertThat(c.truncated()).isTrue();
    assertThat(c.accepts(0, "robin")).isFalse(); // from a generation too old to know about: thrown away
    assertThat(c.accepts(ResetChain.MAX, "robin")).isTrue();
  }

  @Test
  void markerNormalizesRetainList() {
    ResetMarker m = new ResetMarker(1, "t", 12, List.of(" robin", "jay", "robin", ""));
    assertThat(m.retainSpecies()).containsExactly("jay", "robin");
    assertThat(new ResetMarker(1, "t", 12, null).retainSpecies()).isEmpty();
  }
}
