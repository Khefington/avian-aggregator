package io.avian.common.sim;

import io.avian.common.csv.SightingParser;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.SplittableRandom;

/**
 * Simulated GPS-tagged birds migrating along the four North American flyways.
 *
 * <p>Each tag belongs to a migratory species and one flyway route (a polyline from the breeding
 * grounds in the north to the wintering grounds in the south) and keeps a fixed offset from the
 * route's center line. Its position is a function of <em>time</em>: it shuttles south and north
 * along the route with a period of 30 to 60 minutes (migration, sped up for the demo).
 *
 * <p>A tag's identity (species, route, offset, phase) depends only on its number, never on the run's
 * seed, and its position only on the clock. So every generator, at any moment, continues the same
 * birds on the same paths: a test file, then the scenario player, then a restart all extend each
 * track smoothly. The seed only picks the small per-fix GPS jitter.
 */
public final class TagModel {

  /** A flyway's center line, north to south, as {lat, lon} points. Simplified, for the demo. */
  public record Route(String flyway, double[][] points) {}

  public static final List<Route> ROUTES = List.of(
      new Route("Pacific", new double[][] {
          {60.5, -149.5}, {55.0, -131.0}, {49.0, -123.0}, {45.5, -122.6}, {40.5, -122.2},
          {37.5, -121.0}, {34.5, -118.5}, {32.6, -115.5}, {27.5, -111.0}}),
      new Route("Central", new double[][] {
          {56.0, -111.0}, {52.0, -106.0}, {49.0, -103.5}, {45.5, -100.5}, {41.0, -99.0},
          {37.5, -98.5}, {34.0, -100.5}, {30.5, -98.0}, {27.0, -97.6}}),
      new Route("Mississippi", new double[][] {
          {55.0, -97.0}, {50.5, -95.5}, {47.0, -93.5}, {43.5, -91.2}, {40.0, -90.5},
          {36.5, -89.8}, {33.0, -90.8}, {30.0, -91.0}, {29.2, -90.2}}),
      new Route("Atlantic", new double[][] {
          {52.0, -66.0}, {47.0, -68.5}, {44.0, -69.5}, {41.8, -71.0}, {39.4, -75.0},
          {36.8, -76.2}, {33.5, -79.0}, {30.5, -81.4}, {26.5, -80.6}}));

  /** Migratory species that wear tags here (all also in {@link ScenarioModel#SPECIES}). */
  static final List<String> TAGGED_SPECIES = List.of("Sandhill Crane", "Mallard", "Common Loon",
      "Snowy Egret", "Bald Eagle", "Red-tailed Hawk", "American Robin", "Painted Bunting");

  /** One telemetry row, as written to CSV. */
  public record FixRow(String tagId, String species, String lat, String lon, long fixedAtMs) {
    public String normalizedSpecies() {
      return SightingParser.normalizeSpecies(species);
    }
  }

  private static final class Tag {
    String id;
    String species;
    Route route;
    double offsetKm;   // fixed distance from the center line
    double phase;      // where in its loop the tag is at time 0
    double periodMs;   // one full loop: north end -> south end -> north end
  }

  private final SplittableRandom rnd;
  private final List<Tag> tags = new ArrayList<>();
  private int next;

  public TagModel(long seed, int tagCount) {
    this.rnd = new SplittableRandom(seed ^ 0x5eed7a65L);
    for (int i = 0; i < tagCount; i++) {
      tags.add(tag(i));
    }
  }

  /** Tag number i, the same in every run. */
  private static Tag tag(int i) {
    SplittableRandom r = new SplittableRandom(0x7a6L * 1_000_003L + i);
    Tag t = new Tag();
    t.id = String.format(Locale.ROOT, "TAG-%04d", i + 1);
    t.species = TAGGED_SPECIES.get(r.nextInt(TAGGED_SPECIES.size()));
    t.route = ROUTES.get(r.nextInt(ROUTES.size()));
    t.offsetKm = (r.nextDouble() - 0.5) * 320;
    t.phase = r.nextDouble();
    t.periodMs = (30 + r.nextDouble() * 30) * 60_000;
    return t;
  }

  /** 0 = north end, 1 = south end: a triangle wave over the tag's loop. */
  static double progressAt(double phase, double periodMs, long atMs) {
    double x = (phase + atMs / periodMs) % 1.0;
    return x < 0.5 ? x * 2 : 2 - x * 2;
  }

  public int tagCount() {
    return tags.size();
  }

  /** The next fix, round-robin over the tags, where that tag is at {@code nowMs}. */
  public FixRow nextFix(long nowMs) {
    Tag t = tags.get(next);
    next = (next + 1) % tags.size();
    double progress = progressAt(t.phase, t.periodMs, nowMs);
    double[] p = along(t.route.points(), progress, t.offsetKm + (rnd.nextDouble() - 0.5) * 12);
    return new FixRow(t.id, t.species, fmt(p[0]), fmt(p[1]), nowMs);
  }

  /**
   * Point at fraction f of the polyline, shifted offsetKm sideways. The sideways direction comes
   * from a short window around the point (not the current segment), so the offset turns smoothly
   * through the route's corners instead of jumping.
   */
  static double[] along(double[][] pts, double f, double offsetKm) {
    double[] c = center(pts, f);
    double[] ahead = center(pts, Math.min(1, f + 0.03));
    double[] behind = center(pts, Math.max(0, f - 0.03));
    double dLat = ahead[0] - behind[0];
    double dLon = (ahead[1] - behind[1]) * Math.cos(Math.toRadians(c[0]));
    double len = Math.hypot(dLat, dLon);
    double lat = c[0];
    double lon = c[1];
    if (len > 0) {
      double deg = offsetKm / 111.0;
      lat += -dLon / len * deg;
      lon += dLat / len * deg / Math.cos(Math.toRadians(lat));
    }
    return new double[] {lat, lon};
  }

  /** Point at fraction f of the polyline's length (in degrees), on the center line. */
  private static double[] center(double[][] pts, double f) {
    double[] seg = new double[pts.length - 1];
    double total = 0;
    for (int i = 0; i < seg.length; i++) {
      seg[i] = Math.hypot(pts[i + 1][0] - pts[i][0], pts[i + 1][1] - pts[i][1]);
      total += seg[i];
    }
    double target = Math.max(0, Math.min(1, f)) * total;
    int i = 0;
    while (i < seg.length - 1 && target > seg[i]) {
      target -= seg[i];
      i++;
    }
    double u = seg[i] == 0 ? 0 : target / seg[i];
    return new double[] {pts[i][0] + (pts[i + 1][0] - pts[i][0]) * u,
        pts[i][1] + (pts[i + 1][1] - pts[i][1]) * u};
  }

  private static String fmt(double v) {
    return String.format(Locale.ROOT, "%.5f", v);
  }
}
