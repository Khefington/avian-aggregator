package io.avian.view.live;

import static org.assertj.core.api.Assertions.assertThat;

import io.avian.common.model.ResetChain;
import io.avian.common.model.ResetMarker;
import java.util.List;
import org.junit.jupiter.api.Test;

/** Tests the rule that decides which totals a view shows after a Clear. */
class ClearFilterTest {

  private static ResetMarker clear(long id, String... retain) {
    return new ResetMarker(id, "test", 12, List.of(retain));
  }

  private static ResetChain chain(ResetMarker... markers) {
    ResetChain c = ResetChain.empty();
    for (ResetMarker m : markers) {
      c = c.append(m);
    }
    return c;
  }

  @Test
  void beforeAnyClearEverythingShows() {
    ClearFilter f = ClearFilter.of(ResetChain.empty(), null, 0);
    assertThat(f.shows(0L, "Robin")).isTrue();
    assertThat(f.shows(null, null)).isTrue();
  }

  @Test
  void aClearHidesOlderTotalsExceptRetainedSpecies() {
    ClearFilter f = ClearFilter.of(chain(clear(100, "Robin")), null, 0);
    assertThat(f.shows(0L, "Robin")).isTrue();
    assertThat(f.shows(0L, "Jay")).isFalse();
    assertThat(f.shows(0L, null)).isFalse(); // effort and zones are never retained
    assertThat(f.shows(100L, "Jay")).isTrue();
  }

  @Test
  void aSpeciesMustBeRetainedByEveryLaterClear() {
    ClearFilter f = ClearFilter.of(chain(clear(100, "Robin"), clear(200, "Jay")), null, 0);
    assertThat(f.shows(0L, "Robin")).isFalse();
    assertThat(f.shows(100L, "Jay")).isTrue();
    assertThat(f.shows(100L, "Robin")).isFalse();
  }

  @Test
  void aGenerationTheViewHasNotHeardOfYetShows() {
    ClearFilter f = ClearFilter.of(chain(clear(100)), null, 0);
    assertThat(f.shows(300L, "Jay")).isTrue();
  }

  @Test
  void aClearThisViewPublishedAppliesBeforeItIsReadBack() {
    ResetMarker mine = clear(200);
    ClearFilter f = ClearFilter.of(chain(clear(100, "Robin")), mine, 0);
    assertThat(f.current()).isEqualTo(200);
    assertThat(f.shows(100L, "Robin")).isFalse();

    ClearFilter readBack = ClearFilter.of(chain(clear(100, "Robin"), mine), mine, 0);
    assertThat(readBack.chain().markers()).hasSize(2);
  }

  @Test
  void totalsWithoutAGenerationCountAsTheStartGeneration() {
    ClearFilter f = ClearFilter.of(chain(clear(100), clear(200)), null, 100);
    assertThat(f.shows(null, "Jay")).isFalse();
    assertThat(ClearFilter.of(chain(clear(100)), null, 100).shows(null, "Jay")).isTrue();
  }
}
