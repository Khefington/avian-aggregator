package io.avian.common.sim;

import io.avian.common.csv.SightingParser;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.Random;
import java.util.UUID;

/**
 * Seeded simulation of birders: who looks where, for how long, and what they see.
 *
 * <p>Observers cluster around cities (that's where people bird), but what they <em>see</em> per
 * hour follows each species' real-ish range. So the raw sightings map is biased toward cities,
 * while "birds per hour of looking" recovers the species ranges. That is the point of collecting
 * effort, and the demo makes it visible.
 *
 * <p>Coordinates are produced as the exact 5-decimal text that goes into the CSV, and everything
 * downstream (file writer, direct-to-Kafka runner, test oracle) uses that same text. File and direct
 * modes therefore produce identical hexagon assignments for the same seed.
 */
public final class ScenarioModel {

  /** A Gaussian cloud: center and spread in degrees. */
  public record Hotspot(double lat, double lon, double sigma) {}

  public record Species(String name, double weight, int maxFlock, List<Hotspot> hotspots) {}

  public record City(double lat, double lon, double weight) {}

  /** One sighting row, as written to CSV. */
  public record SightingRow(String sightingId, String speciesText, String lat, String lon,
      long observedAtMs, int count, String observerId) {
    public String normalizedSpecies() {
      return SightingParser.normalizeSpecies(speciesText);
    }
  }

  /** One checklist row plus the sightings made on it. */
  public record ChecklistRow(String checklistId, String observerId, String lat, String lon,
      long startedAtMs, int durationMinutes, List<SightingRow> sightings) {}

  public static final List<Species> SPECIES = List.of(
      new Species("American Robin", 14, 3, List.of(new Hotspot(41, -88, 3), new Hotspot(40, -76, 3),
          new Hotspot(39, -105, 3), new Hotspot(45, -122, 2), new Hotspot(34, -84, 3))),
      new Species("Northern Cardinal", 11, 2, List.of(new Hotspot(35, -85, 2.8),
          new Hotspot(40, -81, 2.5), new Hotspot(31, -96, 2.5))),
      new Species("Blue Jay", 8, 3, List.of(new Hotspot(40, -78, 3), new Hotspot(43, -88, 2.5))),
      new Species("Mallard", 9, 20, List.of(new Hotspot(44, -95, 3), new Hotspot(38, -90, 2.5),
          new Hotspot(39, -121, 2))),
      new Species("Red-tailed Hawk", 7, 1, List.of(new Hotspot(38, -98, 4.5))),
      new Species("Steller's Jay", 5, 3, List.of(new Hotspot(45, -122, 1.8),
          new Hotspot(39, -106, 2), new Hotspot(37.5, -120, 1.5))),
      new Species("Greater Roadrunner", 3, 1, List.of(new Hotspot(32.5, -111, 2),
          new Hotspot(32.5, -105, 1.8), new Hotspot(31, -99, 1.8))),
      new Species("Bald Eagle", 5, 2, List.of(new Hotspot(47.5, -122, 1.2),
          new Hotspot(45, -93, 1.8), new Hotspot(39, -76.5, 1.2), new Hotspot(29.5, -82, 1.5))),
      new Species("Brown Pelican", 4, 15, List.of(new Hotspot(29.6, -90.5, 1.2),
          new Hotspot(27.3, -82.4, 0.8), new Hotspot(34, -118.8, 0.8))),
      new Species("Sandhill Crane", 4, 200, List.of(new Hotspot(40.7, -99, 0.8),
          new Hotspot(33.8, -106.9, 0.7), new Hotspot(28, -81.6, 0.8))),
      new Species("Painted Bunting", 2, 2, List.of(new Hotspot(30.5, -97.5, 1.8),
          new Hotspot(31.5, -81.5, 1))),
      new Species("Black-capped Chickadee", 6, 6, List.of(new Hotspot(44.5, -90, 2),
          new Hotspot(46, -112, 2), new Hotspot(43, -73, 2))),
      new Species("Anna's Hummingbird", 4, 1, List.of(new Hotspot(37.6, -122.1, 0.8),
          new Hotspot(34, -118.2, 1), new Hotspot(47.5, -122.3, 0.6))),
      new Species("Cactus Wren", 2, 2, List.of(new Hotspot(33.4, -112, 1.2),
          new Hotspot(32.2, -106.5, 1.2))),
      new Species("Snowy Egret", 3, 8, List.of(new Hotspot(29.3, -90.3, 1.2),
          new Hotspot(26.3, -80.8, 0.8), new Hotspot(37.6, -122, 0.7))),
      new Species("Western Meadowlark", 4, 3, List.of(new Hotspot(42.5, -104, 2.5),
          new Hotspot(38, -100, 2.5))),
      new Species("Florida Scrub-Jay", 1, 4, List.of(new Hotspot(28.4, -81.4, 0.5))),
      new Species("Common Loon", 2, 2, List.of(new Hotspot(46.5, -93.5, 1.5),
          new Hotspot(44.5, -71.5, 1.2))));

  /** Where birders live: weights roughly follow metro population. */
  public static final List<City> CITIES = List.of(
      new City(40.71, -74.00, 10), new City(34.05, -118.24, 9), new City(41.88, -87.63, 7),
      new City(29.76, -95.37, 6), new City(33.45, -112.07, 5), new City(39.95, -75.17, 5),
      new City(29.42, -98.49, 3), new City(32.72, -117.16, 4), new City(32.78, -96.80, 5),
      new City(30.27, -97.74, 4), new City(30.33, -81.66, 2), new City(37.77, -122.42, 6),
      new City(39.96, -83.00, 2), new City(47.61, -122.33, 5), new City(39.74, -104.99, 4),
      new City(38.90, -77.04, 5), new City(42.36, -71.06, 5), new City(36.16, -86.78, 2),
      new City(45.52, -122.68, 4), new City(36.17, -115.14, 2), new City(42.33, -83.05, 3),
      new City(44.98, -93.27, 3), new City(33.75, -84.39, 5), new City(25.76, -80.19, 4),
      new City(27.95, -82.46, 3), new City(40.76, -111.89, 2), new City(39.10, -94.58, 2),
      new City(38.63, -90.20, 2), new City(29.95, -90.07, 2), new City(35.08, -106.65, 1),
      new City(32.22, -110.97, 2), new City(35.78, -78.64, 2), new City(35.23, -80.84, 2),
      new City(40.44, -79.99, 2), new City(41.50, -81.69, 2), new City(38.58, -121.49, 2),
      new City(41.26, -95.93, 1), new City(43.62, -116.20, 1), new City(45.78, -108.50, 0.5),
      new City(46.80, -100.78, 0.5));

  /** Rough outline of the continental US (lon, lat). Points outside are re-drawn. */
  static final double[][] LOWER_48 = {
      {-124.7, 48.4}, {-123.0, 49.0}, {-95.2, 49.0}, {-89.6, 48.0}, {-84.8, 46.9}, {-82.4, 45.3},
      {-82.5, 42.0}, {-79.0, 42.8}, {-79.2, 43.5}, {-76.5, 44.2}, {-74.9, 45.0}, {-71.5, 45.0},
      {-69.2, 47.4}, {-67.8, 47.1}, {-67.0, 44.8}, {-70.0, 43.7}, {-70.6, 42.0}, {-73.8, 40.6},
      {-74.0, 39.5}, {-75.5, 38.4}, {-76.0, 36.9}, {-75.5, 35.2}, {-77.9, 33.9}, {-80.9, 32.0},
      {-81.4, 30.4}, {-80.0, 26.7}, {-80.4, 25.2}, {-81.2, 25.1}, {-82.7, 27.5}, {-82.8, 29.2},
      {-84.3, 30.0}, {-86.5, 30.4}, {-89.6, 30.2}, {-89.4, 29.0}, {-91.0, 29.2}, {-93.8, 29.7},
      {-94.8, 29.3}, {-97.2, 27.6}, {-97.4, 25.9}, {-99.1, 26.5}, {-100.3, 28.0}, {-101.4, 29.8},
      {-103.3, 29.0}, {-104.5, 29.6}, {-106.5, 31.8}, {-108.2, 31.3}, {-111.1, 31.3},
      {-114.8, 32.5}, {-117.1, 32.5}, {-118.4, 33.7}, {-120.6, 34.5}, {-121.9, 36.6},
      {-122.5, 37.8}, {-123.8, 39.8}, {-124.4, 42.0}, {-124.1, 46.2}};

  /** Share of checklists from near a city; the rest are spread over the whole country. */
  private static final double CITY_SHARE = 0.7;
  /** Sightings per hour per unit of species density; sets the typical checklist size. */
  private static final double SIGHTINGS_PER_HOUR_PER_DENSITY = 0.6;

  private final Random rnd;
  private final double cityWeight = CITIES.stream().mapToDouble(City::weight).sum();

  public ScenarioModel(long seed) {
    this.rnd = new Random(seed);
  }

  /** Generates one checklist at {@code nowMs} with the sightings made on it (possibly none). */
  public ChecklistRow nextChecklist(long nowMs) {
    double[] where = observerLocation();
    String lat = fmt(where[0]);
    String lon = fmt(where[1]);
    double la = Double.parseDouble(lat);
    double lo = Double.parseDouble(lon);
    int minutes = 15 + (int) Math.round(Math.abs(rnd.nextGaussian()) * 60); // 15 min to ~4 h
    minutes = Math.min(minutes, 6 * 60);
    String observer = "obs-" + (1 + rnd.nextInt(5000));
    String checklistId = new UUID(rnd.nextLong(), rnd.nextLong()).toString();

    double[] density = new double[SPECIES.size()];
    double total = 0;
    for (int i = 0; i < density.length; i++) {
      density[i] = density(SPECIES.get(i), la, lo);
      total += density[i];
    }
    double lambda = Math.min(40, minutes / 60.0 * SIGHTINGS_PER_HOUR_PER_DENSITY * total);
    int n = poisson(lambda);

    List<SightingRow> sightings = new ArrayList<>(n);
    for (int k = 0; k < n; k++) {
      Species sp = SPECIES.get(pick(density, total));
      // A short walk from the checklist spot (~2 km): stays in the same hexagon almost always.
      String sLat = fmt(la + rnd.nextGaussian() * 0.02);
      String sLon = fmt(lo + rnd.nextGaussian() * 0.02);
      int birds = sp.maxFlock() == 1 ? 1
          : 1 + (int) Math.floor(Math.pow(rnd.nextDouble(), 3) * sp.maxFlock());
      // 2% messy casing/spacing, to exercise species normalization.
      String text = rnd.nextInt(50) == 0 ? "  " + sp.name().toUpperCase(Locale.ROOT) + " " : sp.name();
      long observedAt = nowMs - (long) (rnd.nextDouble() * minutes * 60_000L);
      sightings.add(new SightingRow(new UUID(rnd.nextLong(), rnd.nextLong()).toString(), text,
          sLat, sLon, observedAt, birds, observer));
    }
    return new ChecklistRow(checklistId, observer, lat, lon, nowMs - minutes * 60_000L, minutes,
        sightings);
  }

  // ------------------------------------------------------------------ internals

  private double[] observerLocation() {
    for (int tries = 0; tries < 200; tries++) {
      double lat;
      double lon;
      if (rnd.nextDouble() < CITY_SHARE) {
        City c = pickCity();
        lat = c.lat() + rnd.nextGaussian() * 0.5;
        lon = c.lon() + rnd.nextGaussian() * 0.6;
      } else {
        lat = 24.6 + rnd.nextDouble() * (49.3 - 24.6);
        lon = -124.7 + rnd.nextDouble() * (-67.0 + 124.7);
      }
      if (inLower48(lat, lon)) {
        return new double[] {lat, lon};
      }
    }
    return new double[] {39.74, -104.99};
  }

  private City pickCity() {
    double x = rnd.nextDouble() * cityWeight;
    for (City c : CITIES) {
      x -= c.weight();
      if (x <= 0) {
        return c;
      }
    }
    return CITIES.get(CITIES.size() - 1);
  }

  /** Relative abundance of a species at a point: weighted sum of its Gaussian hotspots. */
  static double density(Species s, double lat, double lon) {
    double sum = 0;
    for (Hotspot h : s.hotspots()) {
      double dLat = (lat - h.lat()) / h.sigma();
      double dLon = (lon - h.lon()) / (h.sigma() * 1.2);
      sum += Math.exp(-0.5 * (dLat * dLat + dLon * dLon));
    }
    return s.weight() * sum / s.hotspots().size();
  }

  private int pick(double[] weights, double total) {
    double x = rnd.nextDouble() * total;
    for (int i = 0; i < weights.length; i++) {
      x -= weights[i];
      if (x <= 0) {
        return i;
      }
    }
    return weights.length - 1;
  }

  private int poisson(double lambda) {
    if (lambda <= 0) {
      return 0;
    }
    double l = Math.exp(-lambda);
    double p = 1;
    int k = 0;
    do {
      k++;
      p *= rnd.nextDouble();
    } while (p > l);
    return k - 1;
  }

  static boolean inLower48(double lat, double lon) {
    boolean inside = false;
    for (int i = 0, j = LOWER_48.length - 1; i < LOWER_48.length; j = i++) {
      double xi = LOWER_48[i][0];
      double yi = LOWER_48[i][1];
      double xj = LOWER_48[j][0];
      double yj = LOWER_48[j][1];
      if ((yi > lat) != (yj > lat) && lon < (xj - xi) * (lat - yi) / (yj - yi) + xi) {
        inside = !inside;
      }
    }
    return inside;
  }

  public static String fmt(double v) {
    return String.format(Locale.ROOT, "%.5f", v);
  }
}
