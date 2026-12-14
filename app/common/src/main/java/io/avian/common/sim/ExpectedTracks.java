package io.avian.common.sim;

import io.avian.common.model.RoutePlan;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * The oracle's tagged birds: for each tag, the fixes counted, the newest fix and the current route.
 * It follows the aggregator's rules: a new route starts a new line, so a fix from before the route
 * started is counted but not on the line (its lastFixedAtMs is then null). Not safe to use from two
 * threads at once; ExpectedCounts takes care of that.
 */
final class ExpectedTracks {
  private final Map<String, long[]> tracks = new TreeMap<>(); // tag to {fixes, time of newest fix}
  private final Map<String, String> species = new TreeMap<>();
  private final Map<String, RoutePlan> routes = new TreeMap<>();
  private long totalFixes;

  void addFix(FixRow f) {
    long[] t = tracks.computeIfAbsent(f.tagId(), k -> new long[] {0, Long.MIN_VALUE});
    t[0]++;
    t[1] = Math.max(t[1], f.fixedAtMs());
    species.put(f.tagId(), f.normalizedSpecies());
    totalFixes++;
  }

  void addRoute(RoutePlan p) {
    tracks.computeIfAbsent(p.tagId(), k -> new long[] {0, Long.MIN_VALUE});
    species.put(p.tagId(), p.species());
    routes.put(p.tagId(), p);
  }

  long fixes() {
    return totalFixes;
  }

  int tags() {
    return tracks.size();
  }

  ExpectedTracks copy() {
    ExpectedTracks c = new ExpectedTracks();
    c.addAll(this);
    return c;
  }

  /**
   * Adds every tag from the other key; where both have a route, the other's (the later one) wins.
   */
  void addAll(ExpectedTracks other) {
    other.tracks.forEach((tag, v) -> merge(tag, v));
    species.putAll(other.species);
    routes.putAll(other.routes);
    totalFixes += other.totalFixes;
  }

  /**
   * Adds the other key's tags of the retained species (a Clear retained them); this key's route
   * wins.
   */
  void addKept(ExpectedTracks other, Set<String> keep) {
    other.tracks.forEach((tag, v) -> {
      String sp = other.species.get(tag);
      if (keep.contains(sp)) {
        merge(tag, v);
        species.put(tag, sp);
        RoutePlan r = other.routes.get(tag);
        if (r != null) {
          routes.putIfAbsent(tag, r);
        }
        totalFixes += v[0];
      }
    });
  }

  Map<String, Object> toDocument() {
    Map<String, Object> out = new LinkedHashMap<>();
    tracks.forEach((tag, v) -> {
      RoutePlan r = routes.get(tag);
      boolean onLine = v[1] != Long.MIN_VALUE && (r == null || v[1] >= r.startMs());
      Map<String, Object> t = new LinkedHashMap<>();
      t.put("fixes", v[0]);
      t.put("lastFixedAtMs", onLine ? v[1] : null);
      t.put("species", species.get(tag));
      t.put("routeStartMs", r == null ? null : r.startMs());
      out.put(tag, t);
    });
    return out;
  }

  private void merge(String tag, long[] v) {
    long[] t = tracks.computeIfAbsent(tag, k -> new long[] {0, Long.MIN_VALUE});
    t[0] += v[0];
    t[1] = Math.max(t[1], v[1]);
  }
}
