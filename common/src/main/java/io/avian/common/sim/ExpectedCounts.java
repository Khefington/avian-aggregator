package io.avian.common.sim;

import io.avian.common.geo.H3Cells;
import io.avian.common.model.AggKey;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;

/**
 * The test oracle: what the map must show, computed straight from generated rows, without Kafka.
 * Coordinates are parsed from the same 5-decimal text that ingest parses.
 */
public final class ExpectedCounts {
  private final H3Cells cells;
  private final Map<String, long[]> sightings = new TreeMap<>(); // key -> {sightings, birds}
  private final Map<String, long[]> effort = new TreeMap<>();    // cell -> {checklists, minutes}
  private final Map<String, long[]> tracks = new TreeMap<>();    // tag -> {fixes, lastFixedAtMs}
  private final Map<String, String> trackSpecies = new TreeMap<>();
  private long totalFixes;
  private long totalSightings;
  private long totalBirds;
  private long totalChecklists;
  private long totalMinutes;

  public ExpectedCounts(H3Cells cells) {
    this.cells = cells;
  }

  public synchronized void addSighting(ScenarioModel.SightingRow s) {
    String cell = cells.cellOf(Double.parseDouble(s.lat()), Double.parseDouble(s.lon()));
    long[] c = sightings.computeIfAbsent(AggKey.of(cell, s.normalizedSpecies()), k -> new long[2]);
    c[0]++;
    c[1] += s.count();
    totalSightings++;
    totalBirds += s.count();
  }

  public synchronized void addChecklist(ScenarioModel.ChecklistRow c) {
    String cell = cells.cellOf(Double.parseDouble(c.lat()), Double.parseDouble(c.lon()));
    long[] e = effort.computeIfAbsent(cell, k -> new long[2]);
    e[0]++;
    e[1] += c.durationMinutes();
    totalChecklists++;
    totalMinutes += c.durationMinutes();
  }

  /**
   * Adds another oracle's sightings for the listed species only (no effort): what a Clear that
   * retained those species carries over.
   */
  public void addSightingsOf(ExpectedCounts other, java.util.Set<String> species) {
    Map<String, long[]> copy;
    synchronized (other) {
      copy = new TreeMap<>();
      other.sightings.forEach((k, v) -> copy.put(k, v.clone()));
    }
    Map<String, long[]> trackCopy = new TreeMap<>();
    Map<String, String> trackSp = new TreeMap<>();
    synchronized (other) {
      other.tracks.forEach((k, v) -> trackCopy.put(k, v.clone()));
      trackSp.putAll(other.trackSpecies);
    }
    synchronized (this) {
      copy.forEach((k, v) -> {
        if (species.contains(k.substring(k.indexOf(AggKey.SEPARATOR) + 1))) {
          long[] c = sightings.computeIfAbsent(k, x -> new long[2]);
          c[0] += v[0];
          c[1] += v[1];
          totalSightings += v[0];
          totalBirds += v[1];
        }
      });
      trackCopy.forEach((tag, v) -> {
        if (species.contains(trackSp.get(tag))) {
          mergeTrack(tracks, tag, v);
          trackSpecies.put(tag, trackSp.get(tag));
          totalFixes += v[0];
        }
      });
    }
  }

  /** A combined copy of several oracles. */
  public static ExpectedCounts sum(H3Cells cells, ExpectedCounts... parts) {
    ExpectedCounts out = new ExpectedCounts(cells);
    for (ExpectedCounts p : parts) {
      synchronized (p) {
        p.sightings.forEach((k, v) -> {
          long[] c = out.sightings.computeIfAbsent(k, x -> new long[2]);
          c[0] += v[0];
          c[1] += v[1];
        });
        p.effort.forEach((k, v) -> {
          long[] e = out.effort.computeIfAbsent(k, x -> new long[2]);
          e[0] += v[0];
          e[1] += v[1];
        });
        p.tracks.forEach((tag, v) -> mergeTrack(out.tracks, tag, v));
        out.trackSpecies.putAll(p.trackSpecies);
        out.totalFixes += p.totalFixes;
        out.totalSightings += p.totalSightings;
        out.totalBirds += p.totalBirds;
        out.totalChecklists += p.totalChecklists;
        out.totalMinutes += p.totalMinutes;
      }
    }
    return out;
  }

  public synchronized void addFix(TagModel.FixRow f) {
    long[] t = tracks.computeIfAbsent(f.tagId(), k -> new long[] {0, Long.MIN_VALUE});
    t[0]++;
    t[1] = Math.max(t[1], f.fixedAtMs());
    trackSpecies.put(f.tagId(), f.normalizedSpecies());
    totalFixes++;
  }

  public synchronized long fixes() {
    return totalFixes;
  }

  private static void mergeTrack(Map<String, long[]> into, String tag, long[] v) {
    long[] t = into.computeIfAbsent(tag, k -> new long[] {0, Long.MIN_VALUE});
    t[0] += v[0];
    t[1] = Math.max(t[1], v[1]);
  }

  public synchronized long sightings() {
    return totalSightings;
  }

  public synchronized long birds() {
    return totalBirds;
  }

  public synchronized long checklists() {
    return totalChecklists;
  }

  public synchronized long minutes() {
    return totalMinutes;
  }

  /** JSON-ready document: totals, per (cell|species) counts and per-cell effort. */
  public synchronized Map<String, Object> toDocument() {
    Map<String, Object> cellsJson = new LinkedHashMap<>();
    sightings.forEach((k, v) -> cellsJson.put(k, Map.of("sightings", v[0], "birds", v[1])));
    Map<String, Object> effortJson = new LinkedHashMap<>();
    effort.forEach((k, v) -> effortJson.put(k, Map.of("checklists", v[0], "minutes", v[1])));
    Map<String, Object> doc = new LinkedHashMap<>();
    doc.put("totals", Map.of("sightings", totalSightings, "birds", totalBirds,
        "keys", sightings.size(), "checklists", totalChecklists, "minutes", totalMinutes,
        "fixes", totalFixes, "tags", tracks.size()));
    Map<String, Object> tracksJson = new LinkedHashMap<>();
    tracks.forEach((k, v) -> tracksJson.put(k, Map.of("fixes", v[0], "lastFixedAtMs", v[1],
        "species", trackSpecies.get(k))));
    doc.put("cells", cellsJson);
    doc.put("effort", effortJson);
    doc.put("tracks", tracksJson);
    return doc;
  }
}
