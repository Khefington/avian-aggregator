package io.avian.common.sim;

import java.util.ArrayList;
import java.util.List;
import java.util.SplittableRandom;

/**
 * Draws one deliberately exaggerated migration leg: the whole length of a flyway, swinging 300 to
 * 700 km to either side in one to two and a half big S-curves. The swing shrinks to nothing at both
 * ends, so one leg joins smoothly onto the next (north, then south, then north again).
 */
final class MigrationLeg {
  /** Points per route: enough for smooth curves on the globe. */
  static final int SAMPLES = 48;

  private MigrationLeg() {}

  /** The leg as [longitude, latitude] points from one end of the flyway to the other. */
  static List<double[]> path(FlywayRoute flyway, boolean northbound, SplittableRandom rnd) {
    double amplitudeKm = (300 + rnd.nextDouble() * 400) * (rnd.nextBoolean() ? 1 : -1);
    double waves = 1 + rnd.nextInt(4) * 0.5;
    double phase = rnd.nextDouble() * Math.PI;
    List<double[]> out = new ArrayList<>(SAMPLES);
    for (int i = 0; i < SAMPLES; i++) {
      double s = i / (double) (SAMPLES - 1);
      double taper = Math.sin(Math.PI * s);
      double offset = amplitudeKm * taper * Math.sin(2 * Math.PI * waves * s + phase);
      double f = northbound ? 1 - s : s; // the flyway's points run north to south
      double[] p = RouteGeometry.along(flyway.points(), f, offset);
      out.add(new double[] {round(p[1]), round(p[0])});
    }
    return out;
  }

  private static double round(double v) {
    return Math.round(v * 10_000d) / 10_000d;
  }
}
