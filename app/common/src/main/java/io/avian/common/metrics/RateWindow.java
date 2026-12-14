package io.avian.common.metrics;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.function.LongSupplier;

/**
 * Measures "events per second" averaged over the last few seconds.
 *
 * Kafka hands over committed reports in bursts (one per commit), so a rate measured between two
 * single reports jumps between 0 and several times the real value. Averaging over a window smooths
 * that out. Until a full window has passed, the average is taken since the start, so the rate is
 * right from the first second. When events stop, the rate falls to 0.
 */
public final class RateWindow {
  // never divide by less than a quarter second, so the first moments don't show huge rates
  private static final long MIN_SPAN_NANOS = 250_000_000L;

  private final long windowNanos;
  private final LongSupplier nanos;
  /** Recent samples, oldest first, as (time, total count so far). */
  private final Deque<long[]> samples = new ArrayDeque<>();
  private long cumulative;
  private long baseTime;
  private long baseCumulative;

  public RateWindow(long windowMillis, LongSupplier nanos) {
    if (windowMillis < 100) {
      throw new IllegalArgumentException("window must be >= 100 ms");
    }
    this.windowNanos = windowMillis * 1_000_000L;
    this.nanos = nanos;
    this.baseTime = nanos.getAsLong();
  }

  public RateWindow(long windowMillis) {
    this(windowMillis, System::nanoTime);
  }

  /** Records that count events happened just now. Negative counts are ignored. */
  public synchronized void add(long count) {
    long now = nanos.getAsLong();
    if (count > 0) {
      cumulative += count;
      samples.addLast(new long[] {now, cumulative});
    }
    advanceBase(now);
  }

  /** Average events per second over about the last window (or since the last reset()). */
  public synchronized double perSecond() {
    long now = nanos.getAsLong();
    advanceBase(now);
    long span = Math.max(MIN_SPAN_NANOS, now - baseTime);
    return (cumulative - baseCumulative) * 1e9 / span;
  }

  /** Forgets everything, for example after a Clear or when a new run starts. */
  public synchronized void reset() {
    samples.clear();
    cumulative = 0;
    baseCumulative = 0;
    baseTime = nanos.getAsLong();
  }

  /** Moves the start of the window forward to the newest sample at or before it. */
  private void advanceBase(long now) {
    while (!samples.isEmpty() && samples.peekFirst()[0] <= now - windowNanos) {
      long[] s = samples.pollFirst();
      baseTime = s[0];
      baseCumulative = s[1];
    }
    if (samples.isEmpty() && now - baseTime > windowNanos) {
      // Nothing happened for longer than the window: move the start up so the rate reads 0.
      baseTime = now - windowNanos;
      baseCumulative = cumulative;
    }
  }
}
