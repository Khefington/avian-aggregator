package io.avian.common.sim;

import io.avian.common.model.Zone;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.SplittableRandom;

/**
 * The zones a scenario run publishes: the four flyway corridors at the start, then a nesting
 * sanctuary or an avian-flu control zone every EVERY_MS, taking turns, up to MAX_ZONES. All made
 * up. After a Clear, restart begins the schedule again.
 */
public final class ZoneModel {
  static final long EVERY_MS = 5_000;
  static final int MAX_ZONES = 12;
  private static final double CORRIDOR_KM = 220;

  private final SplittableRandom rnd;
  private final String run;
  private long restartedAtMs = Long.MIN_VALUE;
  private int published;
  private int serial;

  public ZoneModel(long seed) {
    this.rnd = new SplittableRandom(seed ^ 0x20e5L);
    this.run = Long.toString(seed & 0xffffffL, 36);
  }

  /** The zones due by nowMs: the flyways first, then the scheduled ones. */
  public List<Zone> due(long nowMs) {
    List<Zone> out = new ArrayList<>();
    if (restartedAtMs == Long.MIN_VALUE) {
      restart(nowMs, out);
    }
    while (published < MAX_ZONES && nowMs >= restartedAtMs + (published + 1) * EVERY_MS) {
      out.add(next(restartedAtMs + (published + 1) * EVERY_MS));
    }
    return out;
  }

  /** After a Clear: the flyways again, and the schedule from the beginning. */
  public List<Zone> restart(long nowMs) {
    List<Zone> out = new ArrayList<>();
    restart(nowMs, out);
    return out;
  }

  /**
   * A zone outside the schedule. The automatic-Clear test sends one just before the Clear, to check
   * it doesn't survive.
   */
  public Zone extra(long nowMs) {
    return control(nowMs);
  }

  private void restart(long nowMs, List<Zone> out) {
    restartedAtMs = nowMs;
    published = 0;
    for (FlywayRoute f : Flyways.ALL) {
      out.add(Zone.polygon("flyway-" + f.flyway().toLowerCase(Locale.ROOT), Zone.FLYWAY,
          f.flyway() + " Flyway", corridor(f), nowMs));
    }
  }

  private Zone next(long atMs) {
    published++;
    return published % 2 == 1 ? sanctuary(atMs) : control(atMs);
  }

  private Zone sanctuary(long atMs) {
    SimulatedSpecies sp = SpeciesCatalog.SPECIES.get(rnd.nextInt(SpeciesCatalog.SPECIES.size()));
    Hotspot h = sp.hotspots().get(rnd.nextInt(sp.hotspots().size()));
    double radiusKm = 60 + rnd.nextDouble() * 90;
    List<double[]> ring = new ArrayList<>();
    int n = 12;
    for (int i = 0; i < n; i++) {
      double a = 2 * Math.PI * i / n;
      double r = radiusKm * (0.7 + rnd.nextDouble() * 0.6) / 111.0;
      ring.add(new double[] {round(h.lon() + r * Math.cos(a) / Math.cos(Math.toRadians(h.lat()))),
          round(h.lat() + r * Math.sin(a))});
    }
    ring.add(ring.get(0));
    return Zone.polygon(id("sanctuary"), Zone.SANCTUARY, sp.name() + " sanctuary " + run + "-" + serial, ring,
        atMs);
  }

  private Zone control(long atMs) {
    BirderCity c = BirderCities.CITIES.get(rnd.nextInt(BirderCities.CITIES.size()));
    double lat = c.lat() + (rnd.nextDouble() - 0.5);
    double lon = c.lon() + (rnd.nextDouble() - 0.5);
    double radiusKm = 30 + rnd.nextDouble() * 80;
    String id = id("hpai");
    return Zone.circle(id, Zone.HPAI, String.format(Locale.ROOT, "Control zone %s-%02d", run, serial),
        round(lon), round(lat), Math.round(radiusKm), atMs);
  }

  /** A corridor CORRIDOR_KM wide on each side of the flyway's center line, as a closed outline. */
  private static List<double[]> corridor(FlywayRoute f) {
    int n = 24;
    List<double[]> east = new ArrayList<>();
    List<double[]> west = new ArrayList<>();
    for (int i = 0; i < n; i++) {
      double s = i / (double) (n - 1);
      double[] e = RouteGeometry.along(f.points(), s, CORRIDOR_KM);
      double[] w = RouteGeometry.along(f.points(), s, -CORRIDOR_KM);
      east.add(new double[] {round(e[1]), round(e[0])});
      west.add(0, new double[] {round(w[1]), round(w[0])});
    }
    List<double[]> ring = new ArrayList<>(east);
    ring.addAll(west);
    ring.add(east.get(0));
    return ring;
  }

  private String id(String kind) {
    serial++;
    return kind + "-" + run + "-" + serial;
  }

  private static double round(double v) {
    return Math.round(v * 10_000d) / 10_000d;
  }
}
