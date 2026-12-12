package io.avian.common.sim;

import static org.assertj.core.api.Assertions.assertThat;

import org.junit.jupiter.api.Test;

class TagModelTest {
  private static double dist(TagModel.FixRow a, TagModel.FixRow b) {
    return Math.hypot(Double.parseDouble(a.lat()) - Double.parseDouble(b.lat()),
        Double.parseDouble(a.lon()) - Double.parseDouble(b.lon()));
  }

  @Test
  void aTagIsTheSameBirdInEveryRunWhateverTheSeed() {
    long t = 1_795_000_000_000L;
    TagModel a = new TagModel(1, 200);
    TagModel b = new TagModel(999, 200);
    for (int i = 0; i < 200; i++) {
      TagModel.FixRow fa = a.nextFix(t);
      TagModel.FixRow fb = b.nextFix(t);
      assertThat(fa.tagId()).isEqualTo(fb.tagId());
      assertThat(fa.species()).isEqualTo(fb.species());
      assertThat(dist(fa, fb)).isLessThan(0.25); // only the per-fix GPS jitter differs
    }
  }

  @Test
  void tracksAreContinuousOverTime() {
    TagModel m = new TagModel(5, 1);
    TagModel.FixRow prev = m.nextFix(0);
    for (long t = 10_000; t < 3_600_000; t += 10_000) {
      TagModel.FixRow f = m.nextFix(t);
      assertThat(dist(prev, f)).as("jump at %d ms", t).isLessThan(0.6); // degrees per 10 s
      prev = f;
    }
  }

  @Test
  void progressShuttlesBetweenTheEnds() {
    assertThat(TagModel.progressAt(0, 1000, 0)).isZero();
    assertThat(TagModel.progressAt(0, 1000, 500)).isEqualTo(1.0);
    assertThat(TagModel.progressAt(0, 1000, 250)).isEqualTo(0.5);
    assertThat(TagModel.progressAt(0, 1000, 750)).isEqualTo(0.5);
  }
}
