package io.avian.common.model;

import java.util.List;

/**
 * A tagged bird's predicted route for one leg: where it is expected to be from {@code startMs} to
 * {@code endMs}. Published before the leg's first fix, on the same partition (keyed by tag), so the
 * globe can draw the route dashed and the bird's actual fixes solid over it.
 *
 * @param path {@code [lon, lat]} at evenly spaced moments from start to end (at least 2 points)
 */
public record RoutePlan(String tagId, String species, long startMs, long endMs,
    List<double[]> path) {

  /** How far along the leg {@code t} is: 0 at the start, 1 at the end, clamped. */
  public double progressAt(long t) {
    if (endMs <= startMs) {
      return 1;
    }
    return Math.max(0, Math.min(1, (t - startMs) / (double) (endMs - startMs)));
  }

  /** The expected {@code [lon, lat]} at a progress between 0 and 1, interpolated along the path. */
  public double[] positionAt(double progress) {
    double x = Math.max(0, Math.min(1, progress)) * (path.size() - 1);
    int i = Math.min((int) x, path.size() - 2);
    double f = x - i;
    double[] a = path.get(i);
    double[] b = path.get(i + 1);
    return new double[] {a[0] + (b[0] - a[0]) * f, a[1] + (b[1] - a[1]) * f};
  }
}
