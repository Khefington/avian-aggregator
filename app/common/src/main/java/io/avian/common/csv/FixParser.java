package io.avian.common.csv;

import io.avian.common.model.Fix;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Map;

/**
 * Reads one row of a GPS telemetry CSV file and turns it into a fix (a tagged bird's position at a
 * moment), or explains why the row was rejected. Required columns: tag_id, species, latitude,
 * longitude, timestamp. A fix may be anywhere on Earth, because tagged birds leave the US.
 */
public final class FixParser {
  public static final List<String> REQUIRED =
      List.of("tag_id", "species", "latitude", "longitude", "timestamp");

  private FixParser() {}

  public static void validateHeader(List<String> header) {
    List<String> missing = REQUIRED.stream().filter(c -> !header.contains(c)).toList();
    if (!missing.isEmpty()) {
      throw new IllegalArgumentException("telemetry file is missing columns " + missing
          + "; expected " + REQUIRED);
    }
  }

  public static FixParseResult parse(Map<String, String> row) {
    String tag = row.getOrDefault("tag_id", "").trim();
    if (tag.isEmpty() || tag.length() > 64) {
      return FixParseResult.reject("tag_id is empty or longer than 64 characters");
    }
    String species = SightingParser.normalizeSpecies(row.getOrDefault("species", ""));
    if (species.isEmpty()) {
      return FixParseResult.reject("species is empty");
    }
    double lat;
    double lon;
    try {
      lat = Double.parseDouble(row.getOrDefault("latitude", "").trim());
      lon = Double.parseDouble(row.getOrDefault("longitude", "").trim());
    } catch (NumberFormatException e) {
      return FixParseResult.reject("latitude/longitude not numbers");
    }
    if (lat < -90 || lat > 90 || lon < -180 || lon > 180 || Double.isNaN(lat + lon)) {
      return FixParseResult.reject("latitude/longitude out of range");
    }
    String ts = row.getOrDefault("timestamp", "").trim();
    long at;
    try {
      at = ts.chars().allMatch(Character::isDigit) && !ts.isEmpty() ? Long.parseLong(ts)
          : parseInstant(ts);
    } catch (DateTimeParseException | NumberFormatException e) {
      return FixParseResult.reject("timestamp is neither ISO-8601 nor epoch millis: " + ts);
    }
    return new FixParseResult(new Fix(tag, species, lat, lon, at), null);
  }

  private static long parseInstant(String raw) {
    try {
      return Instant.parse(raw).toEpochMilli();
    } catch (DateTimeParseException e) {
      return OffsetDateTime.parse(raw).toInstant().toEpochMilli();
    }
  }
}
