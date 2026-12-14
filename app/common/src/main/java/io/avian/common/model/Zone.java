package io.avian.common.model;

import com.fasterxml.jackson.annotation.JsonInclude;
import java.util.List;

/**
 * A zone on the map, published by the scenario player: a flyway, a nesting sanctuary, or an avian-
 * flu control zone. Zones are data like sightings: stamped with a generation, counted exactly once
 * and removed by every Clear. They have no species, so even a Clear that retains species removes
 * them.
 *
 * @param kind FLYWAY, SANCTUARY or HPAI (avian-flu control zone)
 * @param ring the outline of a flyway or sanctuary as [longitude, latitude] points; null for a
 *   circle
 * @param lon a control zone's center longitude; null for an outline
 * @param lat a control zone's center latitude; null for an outline
 * @param radiusKm a control zone's radius in km; null for an outline
 */
@JsonInclude(JsonInclude.Include.NON_NULL)
public record Zone(String zoneId, String kind, String name, List<double[]> ring, Double lon,
    Double lat, Double radiusKm, long createdAtMs) {
  public static final String FLYWAY = "flyway";
  public static final String SANCTUARY = "sanctuary";
  public static final String HPAI = "hpai";

  public static Zone polygon(String zoneId, String kind, String name, List<double[]> ring,
      long createdAtMs) {
    return new Zone(zoneId, kind, name, ring, null, null, null, createdAtMs);
  }

  public static Zone circle(String zoneId, String kind, String name, double lon, double lat,
      double radiusKm, long createdAtMs) {
    return new Zone(zoneId, kind, name, null, lon, lat, radiusKm, createdAtMs);
  }
}
