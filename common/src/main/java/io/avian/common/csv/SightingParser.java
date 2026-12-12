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
 * Turns a CSV row into a {@link Sighting} or a rejection reason.
 *
 * <p>Required columns: {@code species, latitude, longitude}. Optional: {@code sighting_id,
 * observed_at} (ISO-8601), {@code count} (default 1), {@code observer_id}.
 */
public final class SightingParser {

  public static final List<String> REQUIRED = List.of("species", "latitude", "longitude");

  /** Parse outcome: exactly one of sighting / reason is set. */
  public record Result(Sighting sighting, String reason) {
    static Result ok(Sighting s) {
      return new Result(s, null);
    }

    static Result reject(String reason) {
      return new Result(null, reason);
    }

    public boolean accepted() {
      return sighting != null;
    }
  }

  private final H3Cells cells;
  private final long defaultObservedAtMs;

  public SightingParser(H3Cells cells, long defaultObservedAtMs) {
    this.cells = cells;
    this.defaultObservedAtMs = defaultObservedAtMs;
  }

  /** Throws if the header is missing a required column: the whole file is unusable. */
  public static void validateHeader(List<String> header) {
    List<String> missing = REQUIRED.stream().filter(c -> !header.contains(c)).toList();
    if (!missing.isEmpty()) {
      throw new IllegalArgumentException("Missing required column(s) " + missing
          + "; header was " + header);
    }
  }

  /**
   * @param fallbackIdSeed used to derive a stable sighting id when the file has none, so a
   *     re-ingested line gets the same id
   */
  public Result parse(Map<String, String> row, String fallbackIdSeed) {
    if (row.containsKey("__field_count_mismatch__")) {
      return Result.reject("field count: " + row.get("__field_count_mismatch__"));
    }
    String species = normalizeSpecies(row.getOrDefault("species", ""));
    if (species.isEmpty()) {
      return Result.reject("species is blank");
    }
    if (species.contains(AggKey.SEPARATOR)) {
      return Result.reject("species may not contain '|'");
    }

    double lat;
    double lon;
    try {
      lat = Double.parseDouble(row.getOrDefault("latitude", ""));
      lon = Double.parseDouble(row.getOrDefault("longitude", ""));
    } catch (NumberFormatException e) {
      return Result.reject("latitude/longitude not numeric");
    }
    if (!Double.isFinite(lat) || lat < -90 || lat > 90) {
      return Result.reject("latitude out of range: " + lat);
    }
    if (!Double.isFinite(lon) || lon < -180 || lon > 180) {
      return Result.reject("longitude out of range: " + lon);
    }

    int count = 1;
    String countRaw = row.getOrDefault("count", "");
    if (!countRaw.isEmpty()) {
      try {
        count = Integer.parseInt(countRaw);
      } catch (NumberFormatException e) {
        return Result.reject("count not an integer: " + countRaw);
      }
      if (count < 1 || count > 100_000) {
        return Result.reject("count out of range: " + count);
      }
    }

    long observedAt = defaultObservedAtMs;
    String observedRaw = row.getOrDefault("observed_at", "");
    if (!observedRaw.isEmpty()) {
      try {
        observedAt = parseInstant(observedRaw);
      } catch (DateTimeParseException e) {
        return Result.reject("observed_at not ISO-8601: " + observedRaw);
      }
    }

    String id = row.getOrDefault("sighting_id", "");
    if (id.isEmpty()) {
      id = UUID.nameUUIDFromBytes(fallbackIdSeed.getBytes(StandardCharsets.UTF_8)).toString();
    }

    String observer = row.getOrDefault("observer_id", "");
    String cell = cells.cellOf(lat, lon);
    return Result.ok(new Sighting(id, species, lat, lon, observedAt, count,
        observer.isEmpty() ? null : observer, cell));
  }

  /** "  american   ROBIN " becomes "American Robin"; "red-tailed hawk" becomes "Red-tailed Hawk". */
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
