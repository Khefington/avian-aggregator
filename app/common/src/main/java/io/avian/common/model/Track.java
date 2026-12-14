package io.avian.common.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.ArrayList;
import java.util.List;

/**
 * One tagged bird's track: its GPS fixes in time order, its planned route (if one was sent) and how
 * many fixes were counted. The count is the exactly-once check: it must equal how many were sent.
 *
 * At most MAX_POINTS points are kept. The newest NEWEST_KEPT stay at full detail and older ones are
 * thinned (every other one is dropped, but never the first), so a long leg still draws from where
 * the bird started to where it is now.
 *
 * @param points one [longitude, latitude, time in ms] per fix; positions rounded to about 10 m
 * @param plan the current leg's planned route, or null
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record Track(String tagId, String species, long fixes, List<double[]> points,
    RoutePlan plan) {
  public static final int MAX_POINTS = 120;
  public static final int NEWEST_KEPT = 60;

  public static Track first(Fix f) {
    return new Track(f.tagId(), f.species(), 1, List.of(point(f)), null);
  }

  /** A bird whose route is known before its first fix. */
  public static Track planned(RoutePlan plan) {
    return new Track(plan.tagId(), plan.species(), 0, List.of(), plan);
  }

  /**
   * Adds a fix in time order (a late one is put in its place, not at the end) and thins old points.
   * A fix from before the current route started is counted but not drawn: the line belongs to this
   * leg, whichever order the route and a late fix arrive in.
   */
  public Track plus(Fix f) {
    double[] p = point(f);
    if (plan != null && p[2] < plan.startMs()) {
      return new Track(tagId, species, fixes + 1, points, plan);
    }
    List<double[]> next = new ArrayList<>(points.size() + 1);
    next.addAll(points);
    int i = next.size();
    while (i > 0 && next.get(i - 1)[2] > p[2]) {
      i--;
    }
    next.add(i, p);
    return new Track(tagId, species, fixes + 1, thin(next), plan);
  }

  /**
   * Starts a new leg: the new route, and only the fixes from its start on. The same route sent
   * again keeps all fixes.
   */
  public Track withPlan(RoutePlan next) {
    List<double[]> kept = points.stream().filter(p -> p[2] >= next.startMs()).toList();
    return new Track(tagId, next.species(), fixes, kept, next);
  }

  private static List<double[]> thin(List<double[]> pts) {
    if (pts.size() <= MAX_POINTS) {
      return pts;
    }
    int old = pts.size() - NEWEST_KEPT;
    List<double[]> out = new ArrayList<>(pts.size());
    for (int i = 0; i < pts.size(); i++) {
      if (i == 0 || i >= old || i % 2 == 0) {
        out.add(pts.get(i));
      }
    }
    return out;
  }

  private static double[] point(Fix f) {
    return new double[] {round4(f.lon()), round4(f.lat()), f.fixedAtMs()};
  }

  private static double round4(double v) {
    return Math.round(v * 10_000d) / 10_000d;
  }
}
