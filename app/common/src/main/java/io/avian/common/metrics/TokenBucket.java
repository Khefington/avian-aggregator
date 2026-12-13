package io.avian.common.metrics;

import java.util.function.LongSupplier;

/**
 * Rate limiter for the scenario player: {@link #take()} returns how many messages may be sent now.
 *
 * <p>Runs on a monotonic clock ({@link System#nanoTime()} by default). The 0.3.0 version used the
 * wall clock, and a 1 ms backwards step (routine on WSL2 and VMs) made the token count negative,
 * which surfaced as {@code IllegalArgumentException: Illegal Capacity: -19} and stopped the run.
 * Time is still guarded here so an injected or misbehaving clock can never yield a negative count.
 */
public final class TokenBucket {
  private final double ratePerSecond;
  private final double burst;
  private final LongSupplier nanos;
  private double tokens;
  private long last;

  /**
   * @param ratePerSecond tokens added per second
   * @param burst at most this many tokens accumulate, so a stall can't release a flood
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

  /** Whole tokens available now; they are consumed. Never negative. */
  public int take() {
    long now = nanos.getAsLong();
    long elapsed = now - last;
    if (elapsed > 0) {
      tokens = Math.min(burst, tokens + ratePerSecond * elapsed / 1e9);
      last = now;
    }
    // A clock that went backwards adds nothing and does not move 'last' back.
    int n = (int) Math.floor(Math.max(0, tokens));
    tokens -= n;
    return n;
  }
}
