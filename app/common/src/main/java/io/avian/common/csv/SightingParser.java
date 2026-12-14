package io.avian.common.csv;

import io.avian.common.geo.H3Cells;
import io.avian.common.model.AggKey;
import io.avian.common.model.Sighting;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

/**
 * Reads one row of a sightings CSV file and turns it into a sighting, or explains why the row was
 * rejected. Required columns: species, latitude, longitude.
 */
public final class SightingParser {

  public static final List<String> REQUIRED = List.of("species", "latitude", "longitude");

  private final H3Cells cells;
  private final long defaultObservedAtMs;

  public SightingParser(H3Cells cells, long defaultObservedAtMs) {
    this.cells = cells;
    this.defaultObservedAtMs = defaultObservedAtMs;
  }

  /** Stops if the file lacks a required column, because then no row in it can be used. */
  public static void validateHeader(List<String> header) {
    List<String> missing = REQUIRED.stream().filter(c -> !header.contains(c)).toList();
    if (!missing.isEmpty()) {
      throw new IllegalArgumentException("Missing required column(s) " + missing
          + "; header was " + header);
    }
  }

  /**
   * @param fallbackIdSeed used to make up a sighting id when the file has none; the same line
   *   always gets the same id, so reading a file twice can't count it twice
   */
  public SightingParseResult parse(Map<String, String> row, String fallbackIdSeed) {
    if (row.containsKey("__field_count_mismatch__")) {
      return SightingParseResult.reject("field count: " + row.get("__field_count_mismatch__"));
    }
    String species = normalizeSpecies(row.getOrDefault("species", ""));
    if (species.isEmpty()) {
      return SightingParseResult.reject("species is blank");
    }
    if (species.contains(AggKey.SEPARATOR)) {
      return SightingParseResult.reject("species may not contain '|'");
    }

    double lat;
    double lon;
    try {
      lat = Double.parseDouble(row.getOrDefault("latitude", ""));
      lon = Double.parseDouble(row.getOrDefault("longitude", ""));
    } catch (NumberFormatException e) {
      return SightingParseResult.reject("latitude/longitude not numeric");
    }
    if (!Double.isFinite(lat) || lat < -90 || lat > 90) {
      return SightingParseResult.reject("latitude out of range: " + lat);
    }
    if (!Double.isFinite(lon) || lon < -180 || lon > 180) {
      return SightingParseResult.reject("longitude out of range: " + lon);
    }

    int count = 1;
    String countRaw = row.getOrDefault("count", "");
    if (!countRaw.isEmpty()) {
      try {
        count = Integer.parseInt(countRaw);
      } catch (NumberFormatException e) {
        return SightingParseResult.reject("count not an integer: " + countRaw);
      }
      if (count < 1 || count > 100_000) {
        return SightingParseResult.reject("count out of range: " + count);
      }
    }

    long observedAt = defaultObservedAtMs;
    String observedRaw = row.getOrDefault("observed_at", "");
    if (!observedRaw.isEmpty()) {
      try {
        observedAt = parseInstant(observedRaw);
      } catch (DateTimeParseException e) {
        return SightingParseResult.reject("observed_at not ISO-8601: " + observedRaw);
      }
    }

    String id = row.getOrDefault("sighting_id", "");
    if (id.isEmpty()) {
      id = UUID.nameUUIDFromBytes(fallbackIdSeed.getBytes(StandardCharsets.UTF_8)).toString();
    }

    String observer = row.getOrDefault("observer_id", "");
    String cell = cells.cellOf(lat, lon);
    return SightingParseResult.ok(new Sighting(id, species, lat, lon, observedAt, count,
        observer.isEmpty() ? null : observer, cell));
  }

  /**
   * Tidies a species name: "  american   ROBIN " becomes "American Robin", "red-tailed hawk"
   * becomes "Red-tailed Hawk".
   */
  public static String normalizeSpecies(String raw) {
    String collapsed = raw.trim().replaceAll("\\s+", " ").toLowerCase(Locale.ROOT);
    if (collapsed.isEmpty()) {
      return collapsed;
    }
    StringBuilder sb = new StringBuilder(collapsed.length());
    boolean startOfWord = true;
    for (char c : collapsed.toCharArray()) {
      sb.append(startOfWord ? Character.toUpperCase(c) : c);
      startOfWord = c == ' ';
    }
    return sb.toString();
  }

  private static long parseInstant(String raw) {
    try {
      return Instant.parse(raw).toEpochMilli();
    } catch (DateTimeParseException e) {
      return OffsetDateTime.parse(raw).toInstant().toEpochMilli();
    }
  }
}
