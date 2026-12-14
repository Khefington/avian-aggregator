package io.avian.common.metrics;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.ArrayList;
import java.util.concurrent.atomic.AtomicLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/**
 * Tests the "per second" rate maths, including the clock problems that broke it in earlier
 * versions.
 */
class RateMathTest {
  private static final long MS = 1_000_000L;
  private final AtomicLong clock = new AtomicLong(1_000_000 * MS);

  @ParameterizedTest
  @ValueSource(ints = {1_000, 5_000, 20_000, 50_000})
  void clockStepsBackNeverYieldsNegativeCountOrTheOldException(int rate) {
    TokenBucket bucket = new TokenBucket(rate, rate, clock::get);
    clock.addAndGet(100 * MS);
    bucket.take();
    clock.addAndGet(-1 * MS); // the 0.3.0 bug: the clock stepped back 1 ms
    int n = bucket.take();
    assertThat(n).isGreaterThanOrEqualTo(0);
    new ArrayList<>(n); // this crashed with "Illegal Capacity: -19" in 0.3.0
    clock.addAndGet(-5_000 * MS); // a large step back
    assertThat(bucket.take()).isZero();
  }

  @Test
  void deliversTheTargetRateOverTimeWithJitterAndBackSteps() {
    TokenBucket bucket = new TokenBucket(20_000, 20_000, clock::get);
    long sent = 0;
    for (int i = 0; i < 600; i++) { // 60 seconds of 100 ms steps
      clock.addAndGet((i % 7 == 0 ? 130 : 95) * MS);
      if (i % 50 == 0) {
        clock.addAndGet(-2 * MS);
      }
      sent += bucket.take();
    }
    double seconds = (clock.get() - 1_000_000 * MS) / 1e9;
    assertThat(sent / seconds).isBetween(19_000.0, 20_100.0);
  }

  @Test
  void burstIsCappedAfterAStall() {
    TokenBucket bucket = new TokenBucket(5_000, 5_000, clock::get);
    clock.addAndGet(30_000 * MS); // a 30 second pause (Java clean-up, or a laptop asleep)
    assertThat(bucket.take()).isEqualTo(5_000);
  }

  @Test
  void rateWindowIsSteadyForBurstyInput() {
    RateWindow w = new RateWindow(5_000, clock::get);
    // 5,000 a second, arriving as one burst per commit every 500 ms, the way the view receives
    // them.
    for (int i = 0; i < 40; i++) {
      clock.addAndGet(500 * MS);
      w.add(2_500);
      if (i >= 10) {
        assertThat(w.perSecond()).isBetween(4_500.0, 5_500.0);
      }
    }
  }

  @Test
  void rateWindowIsUnbiasedWhenSampleTimesJitter() {
    // The view's meter adds one count about every second, a few ms early or late, and reads it
    // right after. Version 0.3.1-dev divided "events in the last 5 s" by 5 s, so a window that
    // happened to hold 6 samples read 20% high; on average it showed 13% too much in a
    // 3,000-a-second run.
    RateWindow w = new RateWindow(5_000, clock::get);
    java.util.Random rnd = new java.util.Random(42);
    double sum = 0;
    int n = 0;
    for (int i = 0; i < 300; i++) {
      clock.addAndGet((1_000 + rnd.nextInt(9) - 4) * MS); // 996 to 1004 ms
      w.add(3_000);
      if (i >= 10) {
        sum += w.perSecond();
        n++;
      }
    }
    assertThat(sum / n).isBetween(2_970.0, 3_030.0);
  }

  @Test
  void rateWindowDecaysToZeroWhenInputStopsAndResetForgets() {
    RateWindow w = new RateWindow(5_000, clock::get);
    for (int i = 0; i < 10; i++) {
      clock.addAndGet(1_000 * MS);
      w.add(1_000);
    }
    assertThat(w.perSecond()).isBetween(950.0, 1_050.0);
    clock.addAndGet(6_000 * MS);
    assertThat(w.perSecond()).isZero();
    w.add(10);
    w.reset();
    assertThat(w.perSecond()).isZero();
  }

  @Test
  void rateWindowIsRightFromTheFirstSecond() {
    RateWindow w = new RateWindow(5_000, clock::get);
    clock.addAndGet(1_000 * MS);
    w.add(3_000);
    assertThat(w.perSecond()).isBetween(2_900.0, 3_100.0);
  }
}
