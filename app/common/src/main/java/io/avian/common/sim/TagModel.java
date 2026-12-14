package io.avian.common.sim;

import io.avian.common.model.RoutePlan;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.SplittableRandom;

/**
 * Simulated GPS-tagged birds migrating along the four flyways, exaggerated for the demo: every leg
 * runs the whole length of a flyway in big S-curves (see MigrationLeg).
 *
 * A tag's species and flyway depend only on its number, so TAG-0007 is the same bird in every run.
 * Each leg is a planned route. With a fixed leg length (a scenario's duration), one leg lasts the
 * whole run. Without one (a run until stopped), each leg lasts a random 20 to 59 seconds and the
 * next heads back the other way from where it ended. A fix is the bird's place on its leg at that
 * moment, plus a few km of GPS wobble.
 */
public final class TagModel {
  /** The migrating species that carry tags here (each is also in SpeciesCatalog). */
  static final List<String> TAGGED_SPECIES = List.of("Sandhill Crane", "Mallard", "Common Loon",
      "Snowy Egret", "Bald Eagle", "Red-tailed Hawk", "American Robin", "Painted Bunting");

  private final SplittableRandom rnd;
  private final Long legMs;
  private final List<SimulatedTag> tags = new ArrayList<>();
  private final List<RoutePlan> started = new ArrayList<>();
  private int next;

  /** Legs of a random 20 to 59 seconds each. */
  public TagModel(long seed, int tagCount) {
    this(seed, tagCount, null);
  }

  /**
   * @param legMs how long every leg lasts, or null for random 20 to 59 second legs
   */
  public TagModel(long seed, int tagCount, Long legMs) {
    this.rnd = new SplittableRandom(seed ^ 0x5eed7a65L);
    this.legMs = legMs;
    for (int i = 0; i < tagCount; i++) {
      tags.add(tag(i));
    }
  }

  /** Tag number i, the same bird in every run. */
  private static SimulatedTag tag(int i) {
    SplittableRandom r = new SplittableRandom(0x7a6L * 1_000_003L + i);
    SimulatedTag t = new SimulatedTag();
    t.id = String.format(Locale.ROOT, "TAG-%04d", i + 1);
    t.species = TAGGED_SPECIES.get(r.nextInt(TAGGED_SPECIES.size()));
    t.flyway = Flyways.ALL.get(r.nextInt(Flyways.ALL.size()));
    t.northbound = r.nextBoolean();
    return t;
  }

  public int tagCount() {
    return tags.size();
  }

  /** Starts every leg that is due by nowMs, and returns the routes started since the last call. */
  public List<RoutePlan> advance(long nowMs) {
    for (SimulatedTag t : tags) {
      ensureLeg(t, nowMs);
    }
    List<RoutePlan> out = List.copyOf(started);
    started.clear();
    return out;
  }

  /** Every tag's current route (sent again after a Clear). */
  public List<RoutePlan> currentPlans() {
    return tags.stream().filter(t -> t.plan != null).map(t -> t.plan).toList();
  }

  /** The next fix, taking each tag in turn: where that tag is on its leg at nowMs. */
  public FixRow nextFix(long nowMs) {
    SimulatedTag t = tags.get(next);
    next = (next + 1) % tags.size();
    ensureLeg(t, nowMs);
    double[] p = t.plan.positionAt(t.plan.progressAt(nowMs));
    double jitterDeg = 0.04;
    double lon = p[0] + (rnd.nextDouble() - 0.5) * jitterDeg;
    double lat = p[1] + (rnd.nextDouble() - 0.5) * jitterDeg;
    return new FixRow(t.id, t.species, fmt(lat), fmt(lon), nowMs);
  }

  private void ensureLeg(SimulatedTag t, long nowMs) {
    if (t.plan != null && (legMs != null || nowMs < t.plan.endMs())) {
      return; // a fixed-length leg lasts the whole run; afterwards the bird rests at its end
    }
    long start = t.plan == null ? nowMs : t.plan.endMs();
    if (t.plan != null) {
      t.northbound = !t.northbound; // turn around where the last leg ended
    }
    long length = legMs != null ? legMs : 20_000 + rnd.nextInt(40_000);
    t.plan = new RoutePlan(t.id, t.species, start, start + length,
        MigrationLeg.path(t.flyway, t.northbound, rnd));
    if (nowMs >= t.plan.endMs()) {
      ensureLeg(t, nowMs); // a long gap (for example the player was paused): jump ahead
      return;
    }
    started.add(t.plan);
  }

  private static String fmt(double v) {
    return String.format(Locale.ROOT, "%.5f", v);
  }
}
