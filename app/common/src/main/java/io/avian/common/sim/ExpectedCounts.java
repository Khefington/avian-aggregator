package io.avian.common.sim;

import io.avian.common.geo.H3Cells;
import io.avian.common.model.AggKey;
import io.avian.common.model.RoutePlan;
import io.avian.common.model.Zone;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.TreeSet;

/**
 * The test "answer key" (oracle): what the map must show, worked out directly from the simulated
 * reports, without Kafka. Positions are read from the same 5-decimal text the ingest service reads,
 * so both land in the same hexagons.
 */
public final class ExpectedCounts {
  private final H3Cells cells;
  // "hexagon|species" to {sightings, birds}
  private final Map<String, long[]> sightings = new TreeMap<>();
  private final Map<String, long[]> effort = new TreeMap<>();    // hexagon to {checklists, minutes}
  private final ExpectedTracks tracks = new ExpectedTracks();
  private final Set<String> zones = new TreeSet<>();
  private long totalSightings;
  private long totalBirds;
  private long totalChecklists;
  private long totalMinutes;

  public ExpectedCounts(H3Cells cells) {
    this.cells = cells;
  }

  public synchronized void addSighting(SightingRow s) {
    String cell = cells.cellOf(Double.parseDouble(s.lat()), Double.parseDouble(s.lon()));
    long[] c = sightings.computeIfAbsent(AggKey.of(cell, s.normalizedSpecies()), k -> new long[2]);
    c[0]++;
    c[1] += s.count();
    totalSightings++;
    totalBirds += s.count();
  }

  public synchronized void addChecklist(ChecklistRow c) {
    String cell = cells.cellOf(Double.parseDouble(c.lat()), Double.parseDouble(c.lon()));
    long[] e = effort.computeIfAbsent(cell, k -> new long[2]);
    e[0]++;
    e[1] += c.durationMinutes();
    totalChecklists++;
    totalMinutes += c.durationMinutes();
  }

  /**
   * Adds another answer key's sightings, for the listed species only (no effort): what a Clear that
   * kept those species carries over.
   */
  public void addSightingsOf(ExpectedCounts other, Set<String> species) {
    Map<String, long[]> copy;
    synchronized (other) {
      copy = new TreeMap<>();
      other.sightings.forEach((k, v) -> copy.put(k, v.clone()));
    }
    ExpectedTracks otherTracks;
    synchronized (other) {
      otherTracks = other.tracks.copy();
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
      tracks.addKept(otherTracks, species); // zones are never kept by a Clear
    }
  }

  /** A combined copy of several answer keys. */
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
        out.tracks.addAll(p.tracks);
        out.zones.addAll(p.zones);
        out.totalSightings += p.totalSightings;
        out.totalBirds += p.totalBirds;
        out.totalChecklists += p.totalChecklists;
        out.totalMinutes += p.totalMinutes;
      }
    }
    return out;
  }

  public synchronized void addFix(FixRow f) {
    tracks.addFix(f);
  }

  public synchronized void addRoute(RoutePlan p) {
    tracks.addRoute(p);
  }

  public synchronized void addZone(Zone z) {
    zones.add(z.zoneId());
  }

  public synchronized long fixes() {
    return tracks.fixes();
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

  /**
   * The answer key as JSON: totals, sightings per hexagon and species, effort per hexagon, tagged
   * birds and zones.
   */
  public synchronized Map<String, Object> toDocument() {
    Map<String, Object> cellsJson = new LinkedHashMap<>();
    sightings.forEach((k, v) -> cellsJson.put(k, Map.of("sightings", v[0], "birds", v[1])));
    Map<String, Object> effortJson = new LinkedHashMap<>();
    effort.forEach((k, v) -> effortJson.put(k, Map.of("checklists", v[0], "minutes", v[1])));
    Map<String, Object> doc = new LinkedHashMap<>();
    doc.put("totals", Map.of("sightings", totalSightings, "birds", totalBirds,
        "keys", sightings.size(), "checklists", totalChecklists, "minutes", totalMinutes,
        "fixes", tracks.fixes(), "tags", tracks.tags(), "zones", zones.size()));
    doc.put("cells", cellsJson);
    doc.put("effort", effortJson);
    doc.put("tracks", tracks.toDocument());
    doc.put("zones", List.copyOf(zones));
    return doc;
  }
}
