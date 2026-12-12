package io.avian.common.csv;

import io.avian.common.geo.H3Cells;
import io.avian.common.model.Checklist;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * Turns a checklist CSV row into a {@link Checklist} or a rejection reason.
 *
 * <p>Required columns: {@code latitude, longitude, duration_minutes}. Optional:
 * {@code checklist_id, observer_id, started_at} (ISO-8601).
 */
public final class ChecklistParser {

  public static final List<String> REQUIRED = List.of("latitude", "longitude", "duration_minutes");
  /** A day of looking is the most one checklist can claim; longer is a data error. */
  public static final int MAX_MINUTES = 24 * 60;

  /** Parse outcome: exactly one of checklist / reason is set. */
  public record Result(Checklist checklist, String reason) {
    public boolean accepted() {
      return checklist != null;
    }
  }

  private final H3Cells cells;
  private final long defaultStartedAtMs;

  public ChecklistParser(H3Cells cells, long defaultStartedAtMs) {
    this.cells = cells;
    this.defaultStartedAtMs = defaultStartedAtMs;
  }

  public static void validateHeader(List<String> header) {
    List<String> missing = REQUIRED.stream().filter(c -> !header.contains(c)).toList();
    if (!missing.isEmpty()) {
      throw new IllegalArgumentException("Missing required column(s) " + missing
          + "; header was " + header);
    }
  }

  public Result parse(Map<String, String> row, String fallbackIdSeed) {
    if (row.containsKey("__field_count_mismatch__")) {
      return reject("field count: " + row.get("__field_count_mismatch__"));
    }
    double lat;
    double lon;
    try {
      lat = Double.parseDouble(row.getOrDefault("latitude", ""));
      lon = Double.parseDouble(row.getOrDefault("longitude", ""));
    } catch (NumberFormatException e) {
      return reject("latitude/longitude not numeric");
    }
    if (!Double.isFinite(lat) || lat < -90 || lat > 90) {
      return reject("latitude out of range: " + lat);
    }
    if (!Double.isFinite(lon) || lon < -180 || lon > 180) {
      return reject("longitude out of range: " + lon);
    }
    int minutes;
    try {
      minutes = Integer.parseInt(row.getOrDefault("duration_minutes", ""));
    } catch (NumberFormatException e) {
      return reject("duration_minutes not an integer");
    }
    if (minutes < 1 || minutes > MAX_MINUTES) {
      return reject("duration_minutes out of range: " + minutes);
    }
    long startedAt = defaultStartedAtMs;
    String startedRaw = row.getOrDefault("started_at", "");
    if (!startedRaw.isEmpty()) {
      try {
        startedAt = parseInstant(startedRaw);
      } catch (DateTimeParseException e) {
        return reject("started_at not ISO-8601: " + startedRaw);
      }
    }
    String id = row.getOrDefault("checklist_id", "");
    if (id.isEmpty()) {
      id = UUID.nameUUIDFromBytes(fallbackIdSeed.getBytes(StandardCharsets.UTF_8)).toString();
    }
    String observer = row.getOrDefault("observer_id", "");
    return new Result(new Checklist(id, observer.isEmpty() ? null : observer, lat, lon, startedAt,
        minutes, cells.cellOf(lat, lon)), null);
  }

  private static Result reject(String reason) {
    return new Result(null, reason);
  }

  private static long parseInstant(String raw) {
    try {
      return Instant.parse(raw).toEpochMilli();
    } catch (DateTimeParseException e) {
      return OffsetDateTime.parse(raw).toInstant().toEpochMilli();
    }
  }
}
