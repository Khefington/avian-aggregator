package io.avian.common.sim;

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

  /** Share of checklists from near a city; the rest are spread over the whole country. */
  private static final double CITY_SHARE = 0.7;
  /** Sightings per hour per unit of species density; sets the typical checklist size. */
  private static final double SIGHTINGS_PER_HOUR_PER_DENSITY = 0.6;

  private final Random rnd;
  private final double cityWeight =
      BirderCities.CITIES.stream().mapToDouble(BirderCity::weight).sum();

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

    double[] density = new double[SpeciesCatalog.SPECIES.size()];
    double total = 0;
    for (int i = 0; i < density.length; i++) {
      density[i] = density(SpeciesCatalog.SPECIES.get(i), la, lo);
      total += density[i];
    }
    double lambda = Math.min(40, minutes / 60.0 * SIGHTINGS_PER_HOUR_PER_DENSITY * total);
    int n = poisson(lambda);

    List<SightingRow> sightings = new ArrayList<>(n);
    for (int k = 0; k < n; k++) {
      SimulatedSpecies sp = SpeciesCatalog.SPECIES.get(pick(density, total));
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
        BirderCity c = pickCity();
        lat = c.lat() + rnd.nextGaussian() * 0.5;
        lon = c.lon() + rnd.nextGaussian() * 0.6;
      } else {
        lat = 24.6 + rnd.nextDouble() * (49.3 - 24.6);
        lon = -124.7 + rnd.nextDouble() * (-67.0 + 124.7);
      }
      if (Lower48.contains(lat, lon)) {
        return new double[] {lat, lon};
      }
    }
    return new double[] {39.74, -104.99};
  }

  private BirderCity pickCity() {
    double x = rnd.nextDouble() * cityWeight;
    for (BirderCity c : BirderCities.CITIES) {
      x -= c.weight();
      if (x <= 0) {
        return c;
      }
    }
    return BirderCities.CITIES.get(BirderCities.CITIES.size() - 1);
  }

  /** Relative abundance of a species at a point: weighted sum of its Gaussian hotspots. */
  static double density(SimulatedSpecies s, double lat, double lon) {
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

  public static String fmt(double v) {
    return String.format(Locale.ROOT, "%.5f", v);
  }
}
