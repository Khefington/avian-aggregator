package io.avian.common.model;

import java.util.ArrayList;
import java.util.List;

/**
 * The recent path of one tagged bird: its last {@link #MAX_POINTS} fixes, oldest first, plus the
 * total number of fixes counted (the exactly-once check: it must equal what was sent).
 *
 * @param points {@code [lon, lat, fixedAtMs]} per fix; coordinates rounded to 4 decimals (~10 m)
 */
public record Track(String tagId, String species, long fixes, List<double[]> points) {
  public static final int MAX_POINTS = 120;

  public static Track first(Fix f) {
    return new Track(f.tagId(), f.species(), 1, List.of(point(f)));
  }

  /** Adds a fix in time order (late fixes are inserted, not appended) and trims to the newest. */
  public Track plus(Fix f) {
    List<double[]> next = new ArrayList<>(points.size() + 1);
    next.addAll(points);
    double[] p = point(f);
    int i = next.size();
    while (i > 0 && next.get(i - 1)[2] > p[2]) {
      i--;
    }
    next.add(i, p);
    while (next.size() > MAX_POINTS) {
      next.remove(0);
    }
    return new Track(tagId, species, fixes + 1, next);
  }

  private static double[] point(Fix f) {
    return new double[] {round4(f.lon()), round4(f.lat()), f.fixedAtMs()};
  }

  private static double round4(double v) {
    return Math.round(v * 10_000d) / 10_000d;
  }
}
