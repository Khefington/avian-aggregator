package io.avian.common.csv;

import io.avian.common.model.Fix;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Map;

/**
 * Turns a telemetry CSV row into a {@link Fix} or a rejection reason.
 *
 * <p>Required columns: {@code tag_id, species, latitude, longitude, timestamp} (ISO-8601 or epoch
 * millis). Fixes may be anywhere on Earth: tagged birds leave the US.
 */
public final class FixParser {
  public static final List<String> REQUIRED =
      List.of("tag_id", "species", "latitude", "longitude", "timestamp");

  /** Parse outcome: exactly one of fix / reason is set. */
  public record Result(Fix fix, String reason) {
    public boolean accepted() {
      return fix != null;
    }

    static Result reject(String reason) {
      return new Result(null, reason);
    }
  }

  private FixParser() {}

  public static void validateHeader(List<String> header) {
    List<String> missing = REQUIRED.stream().filter(c -> !header.contains(c)).toList();
    if (!missing.isEmpty()) {
      throw new IllegalArgumentException("telemetry file is missing columns " + missing
          + "; expected " + REQUIRED);
    }
  }

  public static Result parse(Map<String, String> row) {
    String tag = row.getOrDefault("tag_id", "").trim();
    if (tag.isEmpty() || tag.length() > 64) {
      return Result.reject("tag_id is empty or longer than 64 characters");
    }
    String species = SightingParser.normalizeSpecies(row.getOrDefault("species", ""));
    if (species.isEmpty()) {
      return Result.reject("species is empty");
    }
    double lat;
    double lon;
    try {
      lat = Double.parseDouble(row.getOrDefault("latitude", "").trim());
      lon = Double.parseDouble(row.getOrDefault("longitude", "").trim());
    } catch (NumberFormatException e) {
      return Result.reject("latitude/longitude not numbers");
    }
    if (lat < -90 || lat > 90 || lon < -180 || lon > 180 || Double.isNaN(lat + lon)) {
      return Result.reject("latitude/longitude out of range");
    }
    String ts = row.getOrDefault("timestamp", "").trim();
    long at;
    try {
      at = ts.chars().allMatch(Character::isDigit) && !ts.isEmpty() ? Long.parseLong(ts)
          : parseInstant(ts);
    } catch (DateTimeParseException | NumberFormatException e) {
      return Result.reject("timestamp is neither ISO-8601 nor epoch millis: " + ts);
    }
    return new Result(new Fix(tag, species, lat, lon, at), null);
  }

  private static long parseInstant(String raw) {
    try {
      return Instant.parse(raw).toEpochMilli();
    } catch (DateTimeParseException e) {
      return OffsetDateTime.parse(raw).toInstant().toEpochMilli();
    }
  }
}
