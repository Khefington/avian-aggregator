package io.avian.common.metrics;

import java.util.ArrayDeque;
import java.util.Deque;
import java.util.function.LongSupplier;

/**
 * Events per second over a sliding window, on a monotonic clock.
 *
 * <p>Kafka delivers committed data in bursts (one per transaction commit), so a rate computed
 * between two arbitrary messages jumps from 0 to several times the true value. This averages over
 * a window instead, and does it the way counter rates are usually computed (as in Prometheus'
 * {@code rate()}): events after a base sample, divided by the time actually elapsed since that
 * sample. Dividing "events seen in the last 5 s" by a fixed 5 s instead is biased: with samples
 * about a second apart and a few ms of timer jitter, the window sometimes holds six of them, and the
 * readout averaged 13% high in a 3k/s run.
 *
 * <p>Until a full window has elapsed the base is the start, so the rate is right from the first
 * second instead of ramping up. When events stop, the base moves past them and the rate falls to 0.
 */
public final class RateWindow {
  private static final long MIN_SPAN_NANOS = 250_000_000L; // never divide by less: no start spikes

  private final long windowNanos;
  private final LongSupplier nanos;
  /** (time, cumulative count after that add), oldest first, all newer than the base. */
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

  /** Records {@code count} events now. Negative counts are ignored. */
  public synchronized void add(long count) {
    long now = nanos.getAsLong();
    if (count > 0) {
      cumulative += count;
      samples.addLast(new long[] {now, cumulative});
    }
    advanceBase(now);
  }

  /** Average events per second over roughly the last window (or since {@link #reset()}). */
  public synchronized double perSecond() {
    long now = nanos.getAsLong();
    advanceBase(now);
    long span = Math.max(MIN_SPAN_NANOS, now - baseTime);
    return (cumulative - baseCumulative) * 1e9 / span;
  }

  /** Forgets everything, e.g. after a Clear or when a new run starts. */
  public synchronized void reset() {
    samples.clear();
    cumulative = 0;
    baseCumulative = 0;
    baseTime = nanos.getAsLong();
  }

  /** The base becomes the newest sample at or before the window start. */
  private void advanceBase(long now) {
    while (!samples.isEmpty() && samples.peekFirst()[0] <= now - windowNanos) {
      long[] s = samples.pollFirst();
      baseTime = s[0];
      baseCumulative = s[1];
    }
    if (samples.isEmpty() && now - baseTime > windowNanos) {
      // Idle for longer than the window: slide the base so the rate reads 0, not a stale average.
      baseTime = now - windowNanos;
      baseCumulative = cumulative;
    }
  }
}
