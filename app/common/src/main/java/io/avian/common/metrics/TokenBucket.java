package io.avian.common.metrics;

import java.util.function.LongSupplier;

/**
 * Paces the scenario player: tells it how many messages it may send right now to keep to its target
 * rate.
 */
public final class TokenBucket {
  private final double ratePerSecond;
  private final double burst;
  private final LongSupplier nanos;
  private double tokens;
  private long last;

  /**
   * @param ratePerSecond messages allowed per second
   * @param burst the most that can build up while waiting, so a pause can't release a flood all at
   *   once
   */
  public TokenBucket(double ratePerSecond, double burst, LongSupplier nanos) {
    if (ratePerSecond <= 0 || burst < 1) {
      throw new IllegalArgumentException("rate must be > 0 and burst >= 1");
    }
    this.ratePerSecond = ratePerSecond;
    this.burst = burst;
    this.nanos = nanos;
    this.last = nanos.getAsLong();
  }

  public TokenBucket(double ratePerSecond, double burst) {
    this(ratePerSecond, burst, System::nanoTime);
  }

  /** How many whole messages may be sent now; those are used up. Never negative. */
  public int take() {
    long now = nanos.getAsLong();
    long elapsed = now - last;
    if (elapsed > 0) {
      tokens = Math.min(burst, tokens + ratePerSecond * elapsed / 1e9);
      last = now;
    }
    // If the clock went backwards, add nothing rather than moving the last time back.
    int n = (int) Math.floor(Math.max(0, tokens));
    tokens -= n;
    return n;
  }
}
