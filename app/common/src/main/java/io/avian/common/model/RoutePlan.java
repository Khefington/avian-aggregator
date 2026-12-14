package io.avian.common.model;

import java.util.List;

/**
 * A tagged bird's planned route for one leg of its journey: where it is expected to be from startMs
 * to endMs. Sent before the leg's first GPS fix and down the same partition, so the globe can draw
 * the route dashed and the bird's real positions as a solid line over it.
 *
 * @param path the route as [longitude, latitude] points at evenly spaced moments from start to end
 *   (at least 2)
 */
public record RoutePlan(String tagId, String species, long startMs, long endMs,
    List<double[]> path) {

  /**
   * How far along the leg the bird is meant to be at time t: 0 at the start, 1 at the end, never
   * outside that.
   */
  public double progressAt(long t) {
    if (endMs <= startMs) {
      return 1;
    }
    return Math.max(0, Math.min(1, (t - startMs) / (double) (endMs - startMs)));
  }

  /** Where the bird should be at a given progress (0 to 1), in between the route's points. */
  public double[] positionAt(double progress) {
    double x = Math.max(0, Math.min(1, progress)) * (path.size() - 1);
    int i = Math.min((int) x, path.size() - 2);
    double f = x - i;
    double[] a = path.get(i);
    double[] b = path.get(i + 1);
    return new double[] {a[0] + (b[0] - a[0]) * f, a[1] + (b[1] - a[1]) * f};
  }
}
